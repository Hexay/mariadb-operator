package azure

import (
	"crypto/x509"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/pki"
)

const mib = int64(1024 * 1024)

func TestUploadStreamOptions(t *testing.T) {
	tests := []struct {
		name          string
		size          int64
		wantBlockSize int64
	}{
		{name: "unknown size", size: -1},
		{name: "empty", size: 0},
		{name: "at limit of default block size", size: 50000 * mib},
		{name: "just above limit", size: 50000*mib + 1, wantBlockSize: mib + 1},
		{name: "exact blocks", size: 100000 * mib, wantBlockSize: 2 * mib},
		{name: "1TiB", size: 1024 * 1024 * mib, wantBlockSize: 21990233},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := uploadStreamOptions(tt.size)
			if tt.wantBlockSize == 0 {
				if opts != nil {
					t.Fatalf("expected default options, got: %v", opts)
				}
				return
			}
			if opts == nil {
				t.Fatal("expected options, got nil")
			}
			if opts.BlockSize != tt.wantBlockSize {
				t.Errorf("unexpected block size, expected: %d got: %d", tt.wantBlockSize, opts.BlockSize)
			}
			if blocks := (tt.size + opts.BlockSize - 1) / opts.BlockSize; blocks > 50000 {
				t.Errorf("block size %d needs %d blocks", opts.BlockSize, blocks)
			}
			defaultBuffers := int64(blob.DefaultConcurrencyValue()) * mib
			if buffers := int64(opts.Concurrency) * opts.BlockSize; opts.Concurrency < 1 || (opts.Concurrency > 1 && buffers > defaultBuffers) {
				t.Errorf("unexpected concurrency %d for block size %d", opts.Concurrency, opts.BlockSize)
			}
		})
	}
}

func TestFPutObjectWithOptionsBlockSize(t *testing.T) {
	tests := []struct {
		name          string
		size          int64
		wantBlockSize int64
	}{
		{
			name:          "default block size",
			size:          10 * mib,
			wantBlockSize: mib,
		},
		{
			name:          "does not fit in 50000 blocks of the default size",
			size:          50001 * mib,
			wantBlockSize: 1048597,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			basePath := t.TempDir()
			filePath := filepath.Join(basePath, "backup.sql")
			var blockSize atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				blockSize.CompareAndSwap(0, r.ContentLength)
				// Stop at the first blocks. The SDK reads the file until the end even after an error, so empty it.
				_ = os.Truncate(filePath, 0)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer server.Close()

			if err := os.WriteFile(filePath, nil, 0600); err != nil {
				t.Fatalf("error creating file: %v", err)
			}
			// Sparse file, it does not use disk space.
			if err := os.Truncate(filePath, tt.size); err != nil {
				t.Fatalf("error truncating file: %v", err)
			}
			client, err := NewAzBlobClient(basePath, "backups", server.URL,
				WithAccountName("test"),
				WithAccountKey(base64.StdEncoding.EncodeToString([]byte("test"))),
			)
			if err != nil {
				t.Fatalf("error creating client: %v", err)
			}

			if err := client.FPutObjectWithOptions(t.Context(), "backup.sql"); err == nil {
				t.Fatal("expected an error, got nil")
			}
			if got := blockSize.Load(); got != tt.wantBlockSize {
				t.Errorf("unexpected block size, expected: %d got: %d", tt.wantBlockSize, got)
			}
		})
	}
}

func TestGetTransport(t *testing.T) {
	ca, err := pki.CreateCA(pki.WithCommonName("test-ca"))
	if err != nil {
		t.Fatalf("error creating CA: %v", err)
	}
	systemPool, err := x509.SystemCertPool()
	if err != nil {
		systemPool = x509.NewCertPool()
	}
	// A CA bundle is added to the system trust chain.
	caPool := systemPool.Clone()
	if ok := caPool.AppendCertsFromPEM(ca.CertPEM); !ok {
		t.Fatal("error adding CA to pool")
	}

	tests := []struct {
		name     string
		opts     AzBlobOpts
		wantErr  bool
		wantPool *x509.CertPool
	}{
		{
			name:     "TLS disabled",
			opts:     AzBlobOpts{TLSEnabled: false},
			wantErr:  false,
			wantPool: nil,
		},
		{
			name:     "TLS enabled without CA bundle",
			opts:     AzBlobOpts{TLSEnabled: true},
			wantErr:  false,
			wantPool: systemPool,
		},
		{
			name:     "TLS enabled with a CA bundle",
			opts:     AzBlobOpts{TLSEnabled: true, TLSCACert: ca.CertPEM},
			wantErr:  false,
			wantPool: caPool,
		},
		{
			name:     "TLS enabled with an empty CA bundle",
			opts:     AzBlobOpts{TLSEnabled: true, TLSCACert: []byte{}},
			wantErr:  true,
			wantPool: nil,
		},
		{
			name:     "TLS enabled with an invalid CA bundle",
			opts:     AzBlobOpts{TLSEnabled: true, TLSCACert: []byte("not a PEM bundle")},
			wantErr:  true,
			wantPool: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport, err := getTransport(&tt.opts)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
			if tt.wantPool == nil {
				return
			}
			httpTransport, ok := transport.(*http.Transport)
			if !ok {
				t.Fatalf("expected an *http.Transport, got %T", transport)
			}
			if httpTransport.TLSClientConfig == nil || httpTransport.TLSClientConfig.RootCAs == nil {
				t.Fatal("expected the root CA pool to be set")
			}
			if !httpTransport.TLSClientConfig.RootCAs.Equal(tt.wantPool) {
				t.Error("unexpected root CA pool")
			}
		})
	}
}
