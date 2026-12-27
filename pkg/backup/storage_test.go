package backup

import (
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mariadb-operator/mariadb-operator/v26/pkg/azure"
	mariadbminio "github.com/mariadb-operator/mariadb-operator/v26/pkg/minio"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const testBucket = "backups"

// fakeBlobServer implements the subset of the S3 and Azure Blob APIs used by BlobBackupStorage. The content of each object is its name.
type fakeBlobServer struct {
	objects map[string]struct{}
}

func newFakeBlobServer(t *testing.T, objects ...string) (*fakeBlobServer, string) {
	t.Helper()
	fake := &fakeBlobServer{objects: make(map[string]struct{})}
	for _, object := range objects {
		fake.objects[object] = struct{}{}
	}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return fake, server.URL
}

func (f *fakeBlobServer) names() []string {
	return slices.Sorted(maps.Keys(f.objects))
}

func (f *fakeBlobServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimLeft(strings.TrimPrefix(r.URL.Path, "/"+testBucket), "/")
	query := r.URL.Query()

	if query.Has("list-type") || query.Get("comp") == "list" {
		var contents, blobs strings.Builder
		for _, object := range f.names() {
			// Some S3 compatible storages drop the leading slash
			if strings.HasPrefix(object, strings.TrimPrefix(query.Get("prefix"), "/")) {
				fmt.Fprintf(&contents, "<Contents><Key>%s</Key></Contents>", object)
				fmt.Fprintf(&blobs, "<Blob><Name>%s</Name></Blob>", object)
			}
		}
		if query.Has("list-type") {
			fmt.Fprintf(w, "<ListBucketResult>%s</ListBucketResult>", contents.String())
		} else {
			fmt.Fprintf(w, "<EnumerationResults><Blobs>%s</Blobs></EnumerationResults>", blobs.String())
		}
		return
	}

	if _, ok := f.objects[name]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method == http.MethodDelete {
		delete(f.objects, name)
		if r.Header.Get("x-ms-version") != "" {
			w.WriteHeader(http.StatusAccepted)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	w.Header().Set("ETag", `"etag"`)
	w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	w.Header().Set("Content-Length", fmt.Sprint(len(name)))
	if r.Method == http.MethodGet {
		_, _ = io.WriteString(w, name)
	}
}

var newBlobStorageFns = map[string]func(serverURL, basePath, prefix string) (BackupStorage, error){
	"S3": func(serverURL, basePath, prefix string) (BackupStorage, error) {
		return NewBlobBackupStorageWithS3(basePath, testBucket, strings.TrimPrefix(serverURL, "http://"),
			NewLogicalBackupProcessor(), logger,
			mariadbminio.WithRegion("us-east-1"),
			mariadbminio.WithPrefix(prefix),
			mariadbminio.WithCredsProviders(&credentials.Static{
				Value: credentials.Value{AccessKeyID: "test", SecretAccessKey: "test", SignerType: credentials.SignatureV4},
			}),
		)
	},
	"Azure": func(serverURL, basePath, prefix string) (BackupStorage, error) {
		return NewBlobBackupStorageWithABS(basePath, testBucket, serverURL,
			NewLogicalBackupProcessor(), logger,
			azure.WithPrefix(prefix),
			azure.WithAccountName("test"),
			azure.WithAccountKey(base64.StdEncoding.EncodeToString([]byte("test"))),
		)
	},
}

func TestBlobBackupStorageRetention(t *testing.T) {
	previousNowFn := now
	now = testTimeFn(mustParseDate(t, "2023-12-22T22:10:00Z"))
	t.Cleanup(func() { now = previousNowFn })

	oldBackups := []string{
		"db.example.com/backup.2023-10-01T00:00:00Z.sql",
		"db.example.com/backup.2023-10-02T00:00:00Z.sql.gz",
	}
	otherObjects := []string{
		"backup.2023-10-01T00:00:00Z.sql",
		"db.example.com.old/backup.2023-10-01T00:00:00Z.sql",
		"db.example.com/backup.2023-12-22T00:00:00Z.sql",
		"db.example.com/backup.foo.sql",
		"db.example.com/export.2023-10-01T00:00:00Z.sql",
		"db.example.com/nested/backup.2023-10-01T00:00:00Z.sql",
		"db.example.com/nested/backup.2023-10-03T00:00:00Z.sql",
		"db.example.com/physicalbackup-20231001000000.xb.gz",
	}

	for name, newStorage := range newBlobStorageFns {
		t.Run(name, func(t *testing.T) {
			fake, serverURL := newFakeBlobServer(t, slices.Concat(oldBackups, otherObjects)...)
			storage, err := newStorage(serverURL, t.TempDir(), "db.example.com")
			if err != nil {
				t.Fatalf("unexpected error creating storage: %v", err)
			}

			fileNames, err := storage.List(t.Context())
			if err != nil {
				t.Fatalf("unexpected error listing backups: %v", err)
			}
			for _, file := range NewLogicalBackupProcessor().GetOldBackupFiles(fileNames, 30*24*time.Hour, logger) {
				if err := storage.Delete(t.Context(), file); err != nil {
					t.Fatalf("unexpected error deleting backup %s: %v", file, err)
				}
			}

			if got := fake.names(); !reflect.DeepEqual(otherObjects, got) {
				t.Fatalf("unexpected remaining objects, expected: %v got: %v", otherObjects, got)
			}
		})
	}
}

func TestBlobBackupStorageRestore(t *testing.T) {
	wantFile := "db.example.com/backup.2023-12-21T00:00:00Z.sql.gz"
	objects := []string{
		"db.example.com/backup.2023-12-20T00:00:00Z.sql",
		wantFile,
		"db.example.com/backup.2023-12-22T00:00:00Z.sql",
		"db.example.com/export.2023-12-21T12:00:00Z.sql",
		"db.example.com/nested/backup.2023-12-21T12:00:00Z.sql",
	}

	for name, newStorage := range newBlobStorageFns {
		for _, prefix := range []string{"db.example.com", "/db.example.com"} {
			t.Run(name+" "+prefix, func(t *testing.T) {
				_, serverURL := newFakeBlobServer(t, objects...)
				basePath := t.TempDir()
				storage, err := newStorage(serverURL, basePath, prefix)
				if err != nil {
					t.Fatalf("unexpected error creating storage: %v", err)
				}

				fileNames, err := storage.List(t.Context())
				if err != nil {
					t.Fatalf("unexpected error listing backups: %v", err)
				}
				file, err := NewLogicalBackupProcessor().GetBackupTargetFile(fileNames, mustParseDate(t, "2023-12-21T13:00:00Z"), logger)
				if err != nil {
					t.Fatalf("unexpected error getting target backup: %v", err)
				}
				if err := storage.Pull(t.Context(), file); err != nil {
					t.Fatalf("unexpected error pulling backup: %v", err)
				}

				content, err := os.ReadFile(GetFilePath(basePath, file))
				if err != nil {
					t.Fatalf("unexpected error reading backup: %v", err)
				}
				if string(content) != wantFile {
					t.Fatalf("unexpected backup, expected: %s got: %s", wantFile, content)
				}
			})
		}
	}
}
