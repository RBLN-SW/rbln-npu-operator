package registry

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	corev1 "k8s.io/api/core/v1"
)

// KMDImage binds the packaged module version to the exact image kubelet pulls.
type KMDImage struct {
	Reference string
	Version   string
}

const linuxOS = "linux"

var packageVersion = regexp.MustCompile(`^[0-9][0-9A-Za-z.+~-]*$`)

// ResolveKMD reads image configs, never layers. The optional existence check
// can be disabled independently; v4 still needs an authoritative KMD version.
func (c *Checker) ResolveKMD(ctx context.Context, imageRef string, secrets []corev1.Secret) (KMDImage, error) {
	if entry, ok := c.cached(imageRef); ok && entry.kmdImage != nil {
		return *entry.kmdImage, nil
	}
	ref, err := name.ParseReference(imageRef)
	if err != nil {
		return KMDImage{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.checkTimeout)
	defer cancel()
	puller, err := remote.NewPuller(c.remoteOptions(ctx, secrets)...)
	if err != nil {
		return KMDImage{}, err
	}
	desc, err := puller.Get(ctx, ref)
	if err != nil {
		return KMDImage{}, err
	}
	version, err := descriptorKMDVersion(ctx, puller, ref.Context(), desc)
	if err != nil {
		return KMDImage{}, err
	}
	resolved := KMDImage{Reference: ref.Context().Digest(desc.Digest.String()).Name(), Version: version}
	c.mu.Lock()
	c.cache[imageRef] = cacheEntry{verdict: VerdictExists, kmdImage: &resolved, expiresAt: c.now().Add(positiveTTL)}
	c.mu.Unlock()
	return resolved, nil
}

// A node pool can include multiple architectures. Choosing the operator's
// own platform would allow a node to pull a different KMD from the same index.
func descriptorKMDVersion(ctx context.Context, puller *remote.Puller, repo name.Repository, desc *remote.Descriptor) (string, error) {
	if !desc.MediaType.IsIndex() {
		img, err := desc.Image()
		if err != nil {
			return "", err
		}
		return imageKMDVersion(img)
	}
	manifest, err := v1.ParseIndexManifest(bytes.NewReader(desc.Manifest))
	if err != nil {
		return "", err
	}
	var common string
	for _, desc := range manifest.Manifests {
		if desc.Platform != nil && desc.Platform.OS != "" && desc.Platform.OS != linuxOS {
			continue // includes BuildKit's unknown/unknown attestations
		}
		child, err := puller.Get(ctx, repo.Digest(desc.Digest.String()))
		if err != nil {
			return "", err
		}
		version, err := descriptorKMDVersion(ctx, puller, repo, child)
		if err != nil {
			return "", err
		}
		if common != "" && version != common {
			return "", fmt.Errorf("linux images have different KMD_VERSION values %q and %q", common, version)
		}
		common = version
	}
	if common == "" {
		return "", fmt.Errorf("image index contains no Linux driver image")
	}
	return common, nil
}

func imageKMDVersion(img v1.Image) (string, error) {
	config, err := img.ConfigFile()
	if err != nil {
		return "", err
	}
	if config.OS != linuxOS {
		return "", fmt.Errorf("expected a Linux driver image, got OS %q", config.OS)
	}
	var version string
	for _, env := range config.Config.Env {
		value, ok := strings.CutPrefix(env, "KMD_VERSION=")
		if !ok {
			continue
		}
		if !packageVersion.MatchString(value) || (version != "" && version != value) {
			return "", fmt.Errorf("driver image has invalid or conflicting KMD_VERSION")
		}
		version = value
	}
	if version == "" {
		return "", fmt.Errorf("driver image is missing KMD_VERSION")
	}
	return version, nil
}
