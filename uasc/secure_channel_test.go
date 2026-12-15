package uasc

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gopcua/opcua/id"
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uacp"
	"github.com/gopcua/opcua/uapolicy"
	"github.com/gopcua/opcua/uatest"
	"github.com/pascaldekloe/goe/verify"
)

func TestShouldReportConnectionError(t *testing.T) {
	tests := []struct {
		name                       string
		resp                       *response
		openSecureChannelRequestID uint32
		want                       bool
	}{
		{"subscription limit", &response{Err: ua.StatusBadTooManySubscriptions, V: &ua.CreateSubscriptionResponse{}}, 0, false},
		{"subscription limit service fault", &response{Err: ua.StatusBadTooManySubscriptions, V: &ua.ServiceFault{}}, 0, false},
		{"invalid node", &response{Err: ua.StatusBadNodeIDUnknown, V: &ua.ReadResponse{}}, 0, false},
		{"secure channel ID invalid", &response{Err: ua.StatusBadSecureChannelIDInvalid, V: &ua.ServiceFault{}}, 0, true},
		{"secure channel closed", &response{Err: ua.StatusBadSecureChannelClosed, V: &ua.ServiceFault{}}, 0, true},
		{"secure channel token unknown", &response{Err: ua.StatusBadSecureChannelTokenUnknown, V: &ua.ServiceFault{}}, 0, true},
		{"session ID invalid", &response{Err: ua.StatusBadSessionIDInvalid, V: &ua.ServiceFault{}}, 0, true},
		{"session closed", &response{Err: ua.StatusBadSessionClosed, V: &ua.ServiceFault{}}, 0, true},
		{"session not activated", &response{Err: ua.StatusBadSessionNotActivated, V: &ua.ServiceFault{}}, 0, true},
		{"subscription ID invalid", &response{Err: ua.StatusBadSubscriptionIDInvalid, V: &ua.ServiceFault{}}, 0, true},
		{"certificate invalid", &response{Err: ua.StatusBadCertificateInvalid, V: &ua.ServiceFault{}}, 0, true},
		{"server not connected", &response{Err: ua.StatusBadServerNotConnected, V: &ua.ServiceFault{}}, 0, true},
		{"server halted", &response{Err: ua.StatusBadServerHalted, V: &ua.ServiceFault{}}, 0, true},
		{"server shutdown", &response{Err: ua.StatusBadShutdown, V: &ua.ServiceFault{}}, 0, true},
		{"wrapped session fault", &response{Err: fmt.Errorf("session: %w", ua.StatusBadSessionIDInvalid), V: &ua.ServiceFault{}}, 0, true},
		{"open secure channel fault", &response{ReqID: 1, Err: ua.StatusBadSecurityChecksFailed, V: &ua.ServiceFault{}}, 1, false},
		{"renew secure channel fault", &response{ReqID: 2, Err: ua.StatusBadNonceInvalid, V: &ua.ServiceFault{}}, 2, false},
		{"transport error", &response{Err: io.EOF}, 0, true},
		{"decode error", &response{Err: ua.StatusBadDecodingError}, 0, true},
		{"success", &response{V: &ua.CreateSubscriptionResponse{}}, 0, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldReportConnectionError(test.resp, test.openSecureChannelRequestID); got != test.want {
				t.Fatalf("shouldReportConnectionError() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestRenewalReportsError(t *testing.T) {
	for _, test := range []struct {
		name       string
		background bool
	}{
		{"scheduled", true},
		{"explicit", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			errCh := make(chan error, 1)
			channel := &SecureChannel{
				c:         &uacp.Conn{},
				cfg:       &Config{SecurityMode: ua.MessageSecurityModeSign, RemoteCertificate: []byte("invalid")},
				closing:   make(chan struct{}),
				errCh:     errCh,
				reqLocker: newConditionLocker(),
				rcvLocker: newConditionLocker(),
			}
			channel.startDispatcher.Do(func() {})
			instance := newChannelInstance(channel)
			channel.activeInstance = instance

			if test.background {
				channel.scheduleRenewal(instance)
			} else if err := channel.Renew(context.Background()); err == nil {
				t.Fatal("Renew() succeeded with an invalid server certificate")
			}

			select {
			case err := <-errCh:
				if err == nil {
					t.Fatal("renewal reported a nil error")
				}
			default:
				t.Fatal("renewal error was not reported to the client monitor")
			}
		})
	}
}

func TestVerifyServerCertificate(t *testing.T) {
	certificate := []byte("server certificate")
	called := 0
	verifyErr := fmt.Errorf("untrusted server certificate")
	channel := &SecureChannel{
		cfg: &Config{
			SecurityPolicyURI: ua.SecurityPolicyURIBasic256Sha256,
			VerifyServerCertificate: func(got []byte) error {
				called++
				if string(got) != string(certificate) {
					t.Fatalf("verified certificate %q, want %q", got, certificate)
				}
				return verifyErr
			},
		},
	}

	if err := channel.verifyServerCertificate(ua.SecurityPolicyURIBasic256Sha256, certificate); err != verifyErr {
		t.Fatalf("verifyServerCertificate() error = %v, want %v", err, verifyErr)
	}
	if called != 1 {
		t.Fatalf("certificate verifier called %d times, want 1", called)
	}
	if err := channel.verifyServerCertificate(ua.SecurityPolicyURINone, certificate); err != ua.StatusBadSecurityPolicyRejected {
		t.Fatalf("verifyServerCertificate() error = %v, want %v", err, ua.StatusBadSecurityPolicyRejected)
	}
	if called != 1 {
		t.Fatalf("certificate verifier called %d times after policy rejection, want 1", called)
	}

	legacy := &SecureChannel{cfg: &Config{}}
	if err := legacy.verifyServerCertificate(ua.SecurityPolicyURINone, certificate); err != nil {
		t.Fatalf("legacy verifyServerCertificate() error = %v, want nil", err)
	}
}

func TestNewRequestMessage(t *testing.T) {
	fixedTime := func() time.Time { return time.Date(2019, 1, 1, 12, 13, 14, 0, time.UTC) }

	buildSecureChannel := func(sc *SecureChannel, instance *channelInstance) *SecureChannel {
		if instance == nil {
			instance = newChannelInstance(sc)
		}
		sc.activeInstance = instance
		sc.activeInstance.sc = sc
		return sc
	}

	tests := []struct {
		name      string
		sechan    *SecureChannel
		req       ua.Request
		authToken *ua.NodeID
		timeout   time.Duration
		m         *Message
	}{
		{
			name: "first-request",
			sechan: buildSecureChannel(&SecureChannel{
				cfg: &Config{},
				// reqhdr: &ua.RequestHeader{},
				time: fixedTime,
			}, nil),
			req: &ua.ReadRequest{},
			m: &Message{
				MessageHeader: &MessageHeader{
					Header: &Header{
						MessageType: MessageTypeMessage,
						ChunkType:   ChunkTypeFinal,
					},
					SymmetricSecurityHeader: &SymmetricSecurityHeader{},
					SequenceHeader: &SequenceHeader{
						SequenceNumber: 1,
						RequestID:      1,
					},
				},
				TypeID: ua.NewFourByteExpandedNodeID(0, id.ReadRequest_Encoding_DefaultBinary),
				Service: &ua.ReadRequest{
					RequestHeader: &ua.RequestHeader{
						AuthenticationToken: ua.NewTwoByteNodeID(0),
						Timestamp:           fixedTime(),
						RequestHandle:       1,
					},
				},
			},
		},
		{
			name: "subsequent-request",
			sechan: buildSecureChannel(
				&SecureChannel{
					cfg:       &Config{},
					requestID: 555,
					// reqhdr: &ua.RequestHeader{
					// 	RequestHandle: 444,
					// },
					time: fixedTime,
				},
				&channelInstance{
					sequenceNumber: 777,
				},
			),
			req: &ua.ReadRequest{},
			m: &Message{
				MessageHeader: &MessageHeader{
					Header: &Header{
						MessageType: MessageTypeMessage,
						ChunkType:   ChunkTypeFinal,
					},
					SymmetricSecurityHeader: &SymmetricSecurityHeader{},
					SequenceHeader: &SequenceHeader{
						SequenceNumber: 778,
						RequestID:      556,
					},
				},
				TypeID: ua.NewFourByteExpandedNodeID(0, id.ReadRequest_Encoding_DefaultBinary),
				Service: &ua.ReadRequest{
					RequestHeader: &ua.RequestHeader{
						AuthenticationToken: ua.NewTwoByteNodeID(0),
						Timestamp:           fixedTime(),
						RequestHandle:       556,
					},
				},
			},
		},
		{
			name: "counter-rollover",
			sechan: buildSecureChannel(
				&SecureChannel{
					cfg:       &Config{},
					requestID: math.MaxUint32,
					time:      fixedTime,
				},
				&channelInstance{
					sequenceNumber: math.MaxUint32 - 1023,
				}),
			req: &ua.ReadRequest{},
			m: &Message{
				MessageHeader: &MessageHeader{
					Header: &Header{
						MessageType: MessageTypeMessage,
						ChunkType:   ChunkTypeFinal,
					},
					SymmetricSecurityHeader: &SymmetricSecurityHeader{},
					SequenceHeader: &SequenceHeader{
						SequenceNumber: 1,
						RequestID:      1,
					},
				},
				TypeID: ua.NewFourByteExpandedNodeID(0, id.ReadRequest_Encoding_DefaultBinary),
				Service: &ua.ReadRequest{
					RequestHeader: &ua.RequestHeader{
						AuthenticationToken: ua.NewTwoByteNodeID(0),
						Timestamp:           fixedTime(),
						RequestHandle:       1,
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := tt.sechan.activeInstance.newRequestMessage(tt.req, tt.sechan.nextRequestID(), tt.authToken, tt.timeout)
			if err != nil {
				t.Fatal(err)
			}
			verify.Values(t, "", m, tt.m)
		})
	}
}

func TestSignAndEncryptVerifyAndDecrypt(t *testing.T) {
	buildSecPolicy := func(bits int, uri string) *uapolicy.EncryptionAlgorithm {
		t.Helper()

		certPEM, keyPEM, err := uatest.GenerateCert("localhost", bits, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}

		block, _ := pem.Decode(keyPEM)
		pk, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}

		certblock, _ := pem.Decode(certPEM)
		remoteX509Cert, err := x509.ParseCertificate(certblock.Bytes)
		if err != nil {
			t.Fatal(err)
		}

		remoteKey := remoteX509Cert.PublicKey.(*rsa.PublicKey)
		alg, _ := uapolicy.Asymmetric(uri, pk, remoteKey)
		return alg
	}

	getConfig := func(uri string) *Config {
		t.Helper()

		if uri == ua.SecurityPolicyURINone {
			return &Config{SecurityMode: ua.MessageSecurityModeNone}
		}
		return &Config{SecurityMode: ua.MessageSecurityModeSignAndEncrypt}
	}

	tests := []struct {
		name string
		c    *channelInstance
		m    *Message
		b    []byte
	}{}

	for _, uri := range ua.SecurityPolicyURIs {
		for i, keyLength := range []int{2048, 4096} {
			if i == 1 && (uri == ua.SecurityPolicyURIBasic128Rsa15 || uri == ua.SecurityPolicyURIBasic256) {
				continue
			}
			tests = append(tests, struct {
				name string
				c    *channelInstance
				m    *Message
				b    []byte
			}{fmt.Sprintf("encrypt/decrypt: bits: %d uri: %s", keyLength, uri),
				&channelInstance{
					sc:   &SecureChannel{cfg: getConfig(uri)},
					algo: buildSecPolicy(keyLength, uri),
				},
				&Message{
					MessageHeader: &MessageHeader{
						Header: &Header{
							MessageType: MessageTypeOpenSecureChannel,
							ChunkType:   ChunkTypeFinal,
						},
						AsymmetricSecurityHeader: &AsymmetricSecurityHeader{
							SecurityPolicyURI: "http://gopcua.example/OPCUA/SecurityPolicy#Foo",
						},
						SequenceHeader: &SequenceHeader{
							SequenceNumber: 1,
							RequestID:      1,
						},
					},
				},
				[]byte{ // OpenSecureChannelRequest
					// Message Header
					// MessageType: OPN
					0x4f, 0x50, 0x4e,
					// Chunk Type: Final
					0x46,
					// MessageSize: 131
					0x8E, 0x00, 0x00, 0x00,
					// SecureChannelID: 0
					0x00, 0x00, 0x00, 0x00,
					// AsymmetricSecurityHeader
					// SecurityPolicyURILength
					0x2e, 0x00, 0x00, 0x00,
					// SecurityPolicyURI
					0x68, 0x74, 0x74, 0x70, 0x3a, 0x2f, 0x2f, 0x67,
					0x6f, 0x70, 0x63, 0x75, 0x61, 0x2e, 0x65, 0x78,
					0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2f, 0x4f, 0x50,
					0x43, 0x55, 0x41, 0x2f, 0x53, 0x65, 0x63, 0x75,
					0x72, 0x69, 0x74, 0x79, 0x50, 0x6f, 0x6c, 0x69,
					0x63, 0x79, 0x23, 0x46, 0x6f, 0x6f,
					// SenderCertificate
					0xff, 0xff, 0xff, 0xff,
					// ReceiverCertificateThumbprint
					0xff, 0xff, 0xff, 0xff,
					// Sequence Header
					// SequenceNumber
					0x01, 0x00, 0x00, 0x00,
					// RequestID
					0x01, 0x00, 0x00, 0x00,
					// TypeID
					0x01, 0x00, 0xbe, 0x01,

					// RequestHeader
					// - AuthenticationToken
					0x00, 0x00,
					// - Timestamp
					0x00, 0x98, 0x67, 0xdd, 0xfd, 0x30, 0xd4, 0x01,
					// - RequestHandle
					0x01, 0x00, 0x00, 0x00,
					// - ReturnDiagnostics
					0xff, 0x03, 0x00, 0x00,
					// - AuditEntry
					0xff, 0xff, 0xff, 0xff,
					// - TimeoutHint
					0x00, 0x00, 0x00, 0x00,
					// - AdditionalHeader
					//   - TypeID
					0x00, 0x00,
					//   - EncodingMask
					0x00,
					// ClientProtocolVersion
					0x00, 0x00, 0x00, 0x00,
					// SecurityTokenRequestType
					0x00, 0x00, 0x00, 0x00,
					// MessageSecurityMode
					0x01, 0x00, 0x00, 0x00,
					// ClientNonce
					0xff, 0xff, 0xff, 0xff,
					// RequestedLifetime
					0x80, 0x8d, 0x5b, 0x00,
				}})
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cipher, err := tt.c.signAndEncrypt(tt.m, tt.b)
			if err != nil {
				t.Fatalf("error: message encrypt: %v", err)
			}

			m := new(MessageChunk)
			if _, err := m.Decode(cipher); err != nil {
				t.Fatalf("error: message decode: %v", err)
			}
			plain, err := tt.c.verifyAndDecrypt(m, cipher)
			if err != nil {
				t.Fatalf("error: message decrypt: %v", err)
			}

			headerLength := 12 + m.AsymmetricSecurityHeader.Len()
			if got, want := plain, tt.b[headerLength:]; !bytes.Equal(got, want) {
				t.Fatalf("got bytes %v want %v", got, want)
			}
		})
	}
}

func TestNewSecureChannel(t *testing.T) {
	t.Run("no connection", func(t *testing.T) {
		_, err := NewSecureChannel("", nil, nil, nil)
		errorContains(t, err, "no connection")
	})
	t.Run("no error channel", func(t *testing.T) {
		_, err := NewSecureChannel("", &uacp.Conn{}, nil, nil)
		errorContains(t, err, "no secure channel config")
	})
	t.Run("no config", func(t *testing.T) {
		_, err := NewSecureChannel("", &uacp.Conn{}, nil, make(chan error))
		errorContains(t, err, "no secure channel config")
	})
	t.Run("uri none, mode not none", func(t *testing.T) {
		cfg := &Config{SecurityPolicyURI: ua.SecurityPolicyURINone, SecurityMode: ua.MessageSecurityModeSign}
		_, err := NewSecureChannel("", &uacp.Conn{}, cfg, make(chan error))
		errorContains(t, err, "invalid channel config: Security policy 'http://opcfoundation.org/UA/SecurityPolicy#None' cannot be used with 'MessageSecurityModeSign'")
	})
	t.Run("uri not none, mode none", func(t *testing.T) {
		cfg := &Config{SecurityPolicyURI: ua.SecurityPolicyURIBasic256, SecurityMode: ua.MessageSecurityModeNone}
		_, err := NewSecureChannel("", &uacp.Conn{}, cfg, make(chan error))
		errorContains(t, err, "Security policy 'http://opcfoundation.org/UA/SecurityPolicy#Basic256' cannot be used with 'MessageSecurityModeNone'")
	})
	t.Run("uri not none, local key missing", func(t *testing.T) {
		cfg := &Config{SecurityPolicyURI: ua.SecurityPolicyURIBasic256, SecurityMode: ua.MessageSecurityModeSign}
		_, err := NewSecureChannel("", &uacp.Conn{}, cfg, make(chan error))
		errorContains(t, err, "invalid channel config: Security policy 'http://opcfoundation.org/UA/SecurityPolicy#Basic256' requires a private key")
	})
}

func errorContains(t *testing.T, err error, msg string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}
	if !strings.Contains(err.Error(), msg) {
		t.Fatalf("error '%s' does not contain '%s'", err, msg)
	}
}
