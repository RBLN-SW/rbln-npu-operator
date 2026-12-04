package registry

import (
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

func kmdTestImage(t *testing.T, arch string, env []string) v1.Image {
	t.Helper()
	img, err := mutate.ConfigFile(empty.Image, &v1.ConfigFile{OS: linuxOS, Architecture: arch, Config: v1.Config{Env: env}})
	if err != nil {
		t.Fatal(err)
	}
	return img
}

func TestResolveKMDPinsImageInspectedBeforeKubeletPull(t *testing.T) {
	host := newTestRegistry(t)
	ref, err := name.ParseReference(host + "/rebellions/driver:4.0.0-ubuntu")
	if err != nil {
		t.Fatal(err)
	}
	img := kmdTestImage(t, "amd64", []string{"RL_VERSION=4.0.0", "KMD_VERSION=4.1.0~dev.5+gabc"})
	if err := remote.Write(ref, img); err != nil {
		t.Fatal(err)
	}
	digest, err := img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	c := NewChecker()
	got, err := c.ResolveKMD(t.Context(), ref.Name(), nil)
	if err != nil || got.Reference != ref.Context().Digest(digest.String()).Name() || got.Version != "4.1.0~dev.5+gabc" {
		t.Fatalf("ResolveKMD() = %+v, %v", got, err)
	}
	if err := remote.Write(ref, kmdTestImage(t, "amd64", nil)); err != nil {
		t.Fatal(err)
	}
	again, err := c.ResolveKMD(t.Context(), ref.Name(), nil)
	if err != nil || again != got {
		t.Fatalf("cached resolution = %+v, %v; want %+v", again, err, got)
	}
	if _, err := NewChecker().ResolveKMD(t.Context(), ref.Name(), nil); err == nil {
		t.Fatal("missing KMD_VERSION accepted after the tag moved")
	}
}

func TestKMDImageIndexRequiresCommonVersion(t *testing.T) {
	const attestationPlatform = "unknown"
	for _, tc := range []struct {
		other   string
		wantErr bool
	}{{"4.1.0", false}, {"4.2.0", true}, {"", true}, {"$(KMD_VERSION)", true}} {
		t.Run(tc.other, func(t *testing.T) {
			var entries []mutate.IndexAddendum
			for arch, version := range map[string]string{"amd64": "4.1.0", "arm64": tc.other, attestationPlatform: ""} {
				os := linuxOS
				if arch == attestationPlatform {
					os = attestationPlatform
				}
				entries = append(entries, mutate.IndexAddendum{
					Add:        kmdTestImage(t, arch, []string{"KMD_VERSION=" + version}),
					Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: os, Architecture: arch}},
				})
			}
			index := mutate.AppendManifests(empty.Index, entries...)
			ref, err := name.ParseReference(newTestRegistry(t) + "/driver/index:4.0")
			if err != nil {
				t.Fatal(err)
			}
			if err := remote.WriteIndex(ref, index); err != nil {
				t.Fatal(err)
			}
			got, err := NewChecker().ResolveKMD(t.Context(), ref.Name(), nil)
			if (err != nil) != tc.wantErr {
				t.Fatalf("resolution = %+v, %v", got, err)
			}
			if !tc.wantErr && (got.Version != "4.1.0" || !strings.Contains(got.Reference, "@sha256:")) {
				t.Fatalf("resolution = %+v", got)
			}
		})
	}
}
