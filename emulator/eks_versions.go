package emulator

import (
	"slices"
	"strconv"
	"strings"
)

// The static catalogs EKS answers from: the Kubernetes versions a cluster may run, the platform
// version and node AMI release each one reports, and the add-ons DescribeAddonVersions lists. Each
// is a snapshot of a published source, named beside it, and goes stale as AWS releases; a refresh
// is a change to this file alone.

// eksKubernetesVersion is one Kubernetes minor version EKS supports.
type eksKubernetesVersion struct {
	// Version is the minor version, "1.36".
	Version string
	// PlatformVersion is the latest EKS platform version for it. The user guide's
	// platform-versions.html: "Clusters are always created with the latest available Amazon EKS
	// platform version (eks.<n>) for the specified Kubernetes version."
	PlatformVersion string
	// ReleaseVersion is the managed node group AMI release a node group of this version reports by
	// default: the amazon-eks-ami v20261216 release's AL2023 release version.
	ReleaseVersion string
}

// eksKubernetesVersions are the versions in standard or extended support on the user guide's
// kubernetes-versions.html — 1.35 to 1.37 standard, 1.32 to 1.34 extended — oldest first, with the
// platform versions platform-versions.html lists as latest for each.
var eksKubernetesVersions = []eksKubernetesVersion{
	{Version: "1.32", PlatformVersion: "eks.60", ReleaseVersion: "1.32.13-20261216"},
	{Version: "1.33", PlatformVersion: "eks.53", ReleaseVersion: "1.33.13-20261216"},
	{Version: "1.34", PlatformVersion: "eks.39", ReleaseVersion: "1.34.13-20261216"},
	{Version: "1.35", PlatformVersion: "eks.29", ReleaseVersion: "1.35.11-20261216"},
	{Version: "1.36", PlatformVersion: "eks.19", ReleaseVersion: "1.36.7-20261216"},
	{Version: "1.37", PlatformVersion: "eks.9", ReleaseVersion: "1.37.3-20261216"},
}

// eksDefaultKubernetesVersion is the version CreateCluster uses when version is omitted. The API
// reference says only "the default version available in Amazon EKS is used. The default version
// might not be the latest version available"; 1.36 is the default eksctl recorded EKS reporting
// (eksctl-io/eksctl#8905), which is observed rather than published.
const eksDefaultKubernetesVersion = "1.36"

// eksLookupVersion returns the catalog entry for a minor version.
func eksLookupVersion(v string) (eksKubernetesVersion, bool) {
	for _, kv := range eksKubernetesVersions {
		if kv.Version == v {
			return kv, true
		}
	}
	return eksKubernetesVersion{}, false
}

// eksMinor returns the minor number of a "1.N" version, or -1 when v is not one.
func eksMinor(v string) int {
	major, minor, ok := strings.Cut(v, ".")
	if !ok || major != "1" {
		return -1
	}
	n, err := strconv.Atoi(minor)
	if err != nil {
		return -1
	}
	return n
}

// eksNodegroupVersions are the node group versions a cluster of version v accepts: its own and the
// three minors before it that the catalog holds, newest first. The list is the one EKS was observed
// answering ("Cluster Kubernetes version 1.35 supports the following Nodegroup Kubernetes versions:
// [1.35, 1.34, 1.33, 1.32]").
func eksNodegroupVersions(v string) []string {
	m := eksMinor(v)
	var out []string
	for i := len(eksKubernetesVersions) - 1; i >= 0; i-- {
		n := eksMinor(eksKubernetesVersions[i].Version)
		if n <= m && n >= m-3 {
			out = append(out, eksKubernetesVersions[i].Version)
		}
	}
	return out
}

// eksAddonVersion is one add-on version and the Kubernetes versions it is compatible with.
type eksAddonVersion struct {
	Version  string
	Clusters []string
}

// eksAddonCatalogEntry is one add-on DescribeAddonVersions lists.
type eksAddonCatalogEntry struct {
	Name     string
	Type     string
	Versions []eksAddonVersion
}

// eksAddonCatalog is the add-ons CreateAddon accepts and DescribeAddonVersions lists, each with the
// latest version the user guide's page for it gives per Kubernetes version (managing-vpc-cni.html,
// managing-coredns.html, managing-kube-proxy.html). That version is the one a create that names no
// addonVersion installs: the pages publish the latest version, not a default, so treating it as
// the default is substrate's reading. Add-ons beyond these three are not in the catalog
// (TODO(#1766): widen it).
var eksAddonCatalog = []eksAddonCatalogEntry{
	{Name: "coredns", Type: "networking", Versions: []eksAddonVersion{
		{Version: "v1.14.7-eksbuild.35", Clusters: []string{"1.35", "1.36", "1.37"}},
		{Version: "v1.13.2-eksbuild.75", Clusters: []string{"1.33", "1.34"}},
		{Version: "v1.11.4-eksbuild.104", Clusters: []string{"1.32"}},
	}},
	{Name: "kube-proxy", Type: "networking", Versions: []eksAddonVersion{
		{Version: "v1.37.0-eksbuild.51", Clusters: []string{"1.37"}},
		{Version: "v1.36.0-eksbuild.77", Clusters: []string{"1.36"}},
		{Version: "v1.35.3-eksbuild.81", Clusters: []string{"1.35"}},
		{Version: "v1.34.6-eksbuild.81", Clusters: []string{"1.34"}},
		{Version: "v1.33.10-eksbuild.81", Clusters: []string{"1.33"}},
		{Version: "v1.32.13-eksbuild.84", Clusters: []string{"1.32"}},
	}},
	{Name: "vpc-cni", Type: "networking", Versions: []eksAddonVersion{
		{Version: "v1.23.2-eksbuild.12", Clusters: []string{"1.32", "1.33", "1.34", "1.35", "1.36", "1.37"}},
	}},
}

// eksLookupAddon returns the catalog entry for an add-on name.
func eksLookupAddon(name string) (eksAddonCatalogEntry, bool) {
	for _, a := range eksAddonCatalog {
		if a.Name == name {
			return a, true
		}
	}
	return eksAddonCatalogEntry{}, false
}

// defaultFor returns the add-on version a cluster of Kubernetes version v installs by default, and
// whether any version supports v.
func (a eksAddonCatalogEntry) defaultFor(v string) (string, bool) {
	for _, av := range a.Versions {
		if slices.Contains(av.Clusters, v) {
			return av.Version, true
		}
	}
	return "", false
}

// supports reports whether version is one of the add-on's versions compatible with Kubernetes v.
func (a eksAddonCatalogEntry) supports(version, v string) bool {
	for _, av := range a.Versions {
		if av.Version == version && slices.Contains(av.Clusters, v) {
			return true
		}
	}
	return false
}
