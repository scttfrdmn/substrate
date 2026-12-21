package iac_test

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// tfLockedAWSVersion matches the AWS provider's version in a dependency lock file.
var tfLockedAWSVersion = regexp.MustCompile(`(?s)provider "registry\.terraform\.io/hashicorp/aws" \{\s*version\s*=\s*"([^"]+)"`)

// tfProviderVersion returns the AWS provider version examples/terraform/.terraform.lock.hcl
// records. It is read rather than written here, so that a Dependabot bump of versions.tf and
// the lock file is the whole change and the journey looks in the mirror for what it will use.
func tfProviderVersion(t *testing.T, src string) string {
	t.Helper()
	lock, err := os.ReadFile(filepath.Join(src, ".terraform.lock.hcl"))
	if err != nil {
		t.Fatalf("read the provider lock file: %v", err)
	}
	m := tfLockedAWSVersion.FindSubmatch(lock)
	if m == nil {
		t.Fatalf("%s/.terraform.lock.hcl records no hashicorp/aws version", src)
	}
	return string(m[1])
}

// tfAddresses is every address `terraform state list` reports after the apply: the
// fourteen kinds of resource the roadmap review applied (#1597), the bucket's public-access
// block and default encryption, the VPC's network controls (#1614), an EC2 instance and the
// public parameter naming its AMI (#1738), its peering with a VPC in a second Region (#1719), an
// EKS cluster with its node group, Fargate profile, add-on and access entry (#1716), and the
// policy documents and add-on version the resources are built from.
var tfAddresses = []string{
	"aws_eks_access_entry.handler",
	"aws_eks_access_policy_association.handler",
	"aws_eks_addon.vpc_cni",
	"aws_eks_cluster.main",
	"aws_eks_fargate_profile.batch",
	"aws_eks_node_group.main",
	"aws_iam_role.eks_cluster",
	"aws_iam_role.eks_node",
	"aws_iam_role.eks_pods",
	"aws_iam_role_policy_attachment.eks_cluster",
	"aws_iam_role_policy_attachment.eks_node_cni",
	"aws_iam_role_policy_attachment.eks_node_ecr",
	"aws_iam_role_policy_attachment.eks_node_worker",
	"aws_iam_role_policy_attachment.eks_pods",
	"aws_subnet.second",
	"data.aws_eks_addon_version.vpc_cni",
	"data.aws_iam_policy_document.assume_ec2",
	"data.aws_iam_policy_document.assume_eks",
	"data.aws_iam_policy_document.assume_fargate_pods",
	"data.aws_iam_policy_document.assume_flow_logs",
	"data.aws_iam_policy_document.assume_lambda",
	"data.aws_iam_policy_document.handler",
	"data.aws_ssm_parameter.al2023",
	"aws_instance.app",
	"aws_cloudwatch_log_group.flow_logs",
	"aws_default_network_acl.main",
	"aws_flow_log.vpc",
	"aws_iam_role.flow_logs",
	"aws_network_acl.private",
	"aws_network_acl_rule.ephemeral_out",
	"aws_network_acl_rule.https_in",
	"aws_vpc_dhcp_options.main",
	"aws_vpc_dhcp_options_association.main",
	"aws_route.to_peer",
	"aws_vpc.peer",
	"aws_vpc_peering_connection.peer",
	"aws_vpc_peering_connection_accepter.peer",
	"aws_cloudwatch_event_rule.nightly",
	"aws_cloudwatch_log_group.handler",
	"aws_cloudwatch_metric_alarm.queue_depth",
	"aws_dynamodb_table.items",
	"aws_iam_policy.handler",
	"aws_iam_role.handler",
	"aws_iam_role_policy_attachment.handler",
	"aws_kms_key.main",
	"aws_lambda_function.handler",
	"aws_s3_bucket.artifacts",
	"aws_s3_bucket_public_access_block.artifacts",
	"aws_s3_bucket_server_side_encryption_configuration.artifacts",
	"aws_s3_bucket_versioning.artifacts",
	"aws_secretsmanager_secret.api",
	"aws_security_group.app",
	"aws_sns_topic.alerts",
	"aws_sqs_queue.jobs",
	"aws_subnet.main",
	"aws_vpc.main",
	"aws_vpc_endpoint.s3", // the VPC's gateway endpoint to S3 (#1718)
}

// terraformBinary returns the Terraform CLI to run: SUBSTRATE_IAC_TERRAFORM if set
// (OpenTofu's `tofu` works too), else `terraform` on PATH. A missing binary fails the test:
// SUBSTRATE_IAC=1 asked for the journey, and skipping would report it as passed.
func terraformBinary(t *testing.T) string {
	t.Helper()
	name := os.Getenv("SUBSTRATE_IAC_TERRAFORM")
	if name == "" {
		name = "terraform"
	}
	path, err := exec.LookPath(name)
	if err != nil {
		t.Fatalf("SUBSTRATE_IAC=1 but %s is not on PATH: %v", name, err)
	}
	return path
}

// terraformMirror returns the directory the AWS provider is installed from:
// TF_PLUGIN_CACHE_DIR, else ~/.terraform.d/plugin-cache. Either is populated by a
// `terraform init` run outside the test, which is the step that needs the network.
// The test reads it as a filesystem mirror, so init inside the test never contacts
// the registry.
func terraformMirror(t *testing.T, version string) string {
	t.Helper()
	dir := os.Getenv("TF_PLUGIN_CACHE_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatalf("home directory: %v", err)
		}
		dir = filepath.Join(home, ".terraform.d", "plugin-cache")
	}
	platform := runtime.GOOS + "_" + runtime.GOARCH
	provider := filepath.Join(dir, "registry.terraform.io", "hashicorp", "aws", version, platform)
	if _, err := os.Stat(provider); err != nil {
		t.Fatalf("the AWS provider %s for %s is not in %s; populate it once, with network, by running\n"+
			"  TF_PLUGIN_CACHE_DIR=%s terraform -chdir=examples/terraform init -backend=false\n(%v)",
			version, platform, dir, dir, err)
	}
	return dir
}

// terraformCLIConfig writes a CLI configuration that installs every provider from
// mirror and from nowhere else, and returns its path.
func terraformCLIConfig(t *testing.T, mirror string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "terraformrc")
	cfg := fmt.Sprintf(`disable_checkpoint = true

provider_installation {
  filesystem_mirror {
    path    = %q
    include = ["registry.terraform.io/*/*"]
  }
}
`, mirror)
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatalf("write terraform CLI config: %v", err)
	}
	return path
}

// TestTerraformJourney applies examples/terraform against substrate, checks that a
// second plan finds nothing to change, destroys it, and checks the state is empty
// (#1519). The recorded run is then replayed into a second fresh deterministic-run server,
// and any response that differs fails the test (#1628). It is replayed rather than run twice
// because Terraform's walk order, and its wall-clock waiters, differ from run to run; see
// [emulator.RunThenReplay].
func TestTerraformJourney(t *testing.T) {
	requireIAC(t)
	tf := terraformBinary(t)
	src := filepath.Join(repoRoot(t), "examples", "terraform")
	mirror := terraformMirror(t, tfProviderVersion(t, src))

	emulator.RunThenReplay(t, iacEpoch, func(t *testing.T, ts *emulator.TestServer) {
		reportRefusals(t, ts)
		dir := t.TempDir()
		copyTree(t, src, dir, ".terraform")
		for _, stale := range []string{"terraform.tfstate", "terraform.tfstate.backup"} {
			_ = os.Remove(filepath.Join(dir, stale))
		}
		env := toolEnv(t, ts,
			"TF_CLI_CONFIG_FILE="+terraformCLIConfig(t, mirror),
			"TF_DATA_DIR="+filepath.Join(t.TempDir(), "tfdata"),
			"TF_IN_AUTOMATION=1",
			"TF_INPUT=0",
			"CHECKPOINT_DISABLE=1",
			// Passed through so a failing call can be read off the provider's own log.
			"TF_LOG="+os.Getenv("TF_LOG"),
			"TF_LOG_PATH="+os.Getenv("TF_LOG_PATH"),
		)
		run := func(args ...string) toolResult {
			t.Helper()
			return mustRunTool(t, dir, env, tf, append(args, "-no-color")...)
		}

		// One operation at a time, so no two requests overlap and the recorded order is the
		// order they ran in, which is the order the replay re-runs them. Overlapping
		// requests can finish in either order, so a replay of them can diverge for that reason
		// alone. SUBSTRATE_IAC_TF_PARALLELISM raises it, which is useful for collecting every
		// failure in one run.
		parallelism := "-parallelism=1"
		if p := os.Getenv("SUBSTRATE_IAC_TF_PARALLELISM"); p != "" {
			parallelism = "-parallelism=" + p
		}

		run("init", "-input=false")
		run("apply", "-input=false", "-auto-approve", parallelism)

		// Convergence: a plan straight after the apply must find nothing to do. Exit 2
		// is "changes present", which means substrate reads back something other
		// than what the apply wrote.
		plan := runTool(t, dir, env, tf, "plan", "-input=false", "-detailed-exitcode", parallelism, "-no-color")
		if plan.exitCode != 0 {
			t.Fatalf("second plan is not empty (exit %d):\n%s\n%s", plan.exitCode, plan.stdout, plan.stderr)
		}

		listed := strings.Fields(run("state", "list").stdout)
		slices.Sort(listed)
		want := slices.Clone(tfAddresses)
		slices.Sort(want)
		if !slices.Equal(listed, want) {
			t.Errorf("state list after apply:\n got %v\nwant %v", listed, want)
		}

		assertTerraformOutputs(t, run("output", "-json").stdout)
		assertTerraformResources(t, ts)
		assertTerraformInstanceRoot(t, run("show", "-json").stdout)

		run("destroy", "-input=false", "-auto-approve", parallelism)
		if left := strings.TrimSpace(run("state", "list").stdout); left != "" {
			t.Errorf("state after destroy is not empty:\n%s", left)
		}
		if status, body := awsCall(t, ts, "s3.amazonaws.com", "HEAD", "/substrate-tf-artifacts", "", nil, ""); status != 404 {
			t.Errorf("bucket after destroy: HeadBucket answered %d, want 404: %s", status, body)
		}
	})
}

// assertTerraformOutputs checks the values `terraform output -json` reports.
func assertTerraformOutputs(t *testing.T, raw string) {
	t.Helper()
	var outputs map[string]struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal([]byte(raw), &outputs); err != nil {
		t.Fatalf("decode outputs: %v\n%s", err, raw)
	}
	checks := []struct {
		name, prefix string
	}{
		{"vpc_id", "vpc-"},
		{"subnet_id", "subnet-"},
		{"bucket", "substrate-tf-artifacts"},
		{"queue_url", "http"},
		{"topic_arn", "arn:aws:sns:" + iacRegion + ":" + iacAccount + ":substrate-tf-alerts"},
		{"table_name", "substrate-tf-items"},
		{"function_arn", "arn:aws:lambda:" + iacRegion + ":" + iacAccount + ":function:substrate-tf-handler"},
		{"eks_endpoint", "https://"},
	}
	for _, c := range checks {
		if got := outputs[c.name].Value; !strings.HasPrefix(got, c.prefix) {
			t.Errorf("output %s = %q, want prefix %q", c.name, got, c.prefix)
		}
	}
	if got := outputs["queue_url"].Value; !strings.HasSuffix(got, "/"+iacAccount+"/substrate-tf-jobs") {
		t.Errorf("output queue_url = %q, want it to end /%s/substrate-tf-jobs", got, iacAccount)
	}
}

// assertTerraformResources reads a few of the applied resources back through the
// AWS API, so the journey checks substrate's state and not only Terraform's.
func assertTerraformResources(t *testing.T, ts *emulator.TestServer) {
	t.Helper()
	status, body := awsCall(t, ts, "s3.amazonaws.com", "GET", "/substrate-tf-artifacts?versioning", "", nil, "")
	if status != 200 || !strings.Contains(body, "<Status>Enabled</Status>") {
		t.Errorf("GetBucketVersioning: %d %s", status, body)
	}
	status, body = awsCall(t, ts, "dynamodb."+iacRegion+".amazonaws.com", "POST", "/",
		"application/x-amz-json-1.0", map[string]string{"X-Amz-Target": "DynamoDB_20120810.DescribeTable"},
		`{"TableName":"substrate-tf-items"}`)
	if status != 200 || !strings.Contains(body, `"TableStatus":"ACTIVE"`) {
		t.Errorf("DescribeTable: %d %s", status, body)
	}
	status, body = awsCall(t, ts, "lambda."+iacRegion+".amazonaws.com", "GET",
		"/2015-03-31/functions/substrate-tf-handler", "", nil, "")
	if status != 200 || !strings.Contains(body, `"Runtime":"nodejs22.x"`) {
		t.Errorf("GetFunction: %d %s", status, body)
	}

	// The instance holds the attributes the configuration set, read the way the provider reads
	// them (#1738).
	status, body = ec2Query(t, ts, "Action=DescribeInstances&Filter.1.Name=tag:Name&Filter.1.Value.1=substrate-tf-app")
	instanceID := xmlElement(body, "instanceId")
	if status != 200 || instanceID == "" {
		t.Fatalf("DescribeInstances: %d %s", status, body)
	}
	if got := xmlElement(body, "httpTokens"); got != "required" {
		t.Errorf("DescribeInstances metadataOptions httpTokens = %q, want required: %s", got, body)
	}
	for attr, want := range map[string]string{
		"disableApiStop":                    "true",
		"instanceInitiatedShutdownBehavior": "terminate",
	} {
		status, body = ec2Query(t, ts, "Action=DescribeInstanceAttribute&InstanceId="+instanceID+"&Attribute="+attr)
		if status != 200 || !strings.Contains(body, "<"+attr+"><value>"+want+"</value></"+attr+">") {
			t.Errorf("DescribeInstanceAttribute %s: %d %s", attr, status, body)
		}
	}
	status, body = ec2Query(t, ts, "Action=DescribeVolumes&Filter.1.Name=attachment.instance-id&Filter.1.Value.1="+instanceID)
	if status != 200 || xmlElement(body, "encrypted") != "true" {
		t.Errorf("DescribeVolumes: the root volume is not encrypted: %d %s", status, body)
	}

	status, body = awsCall(t, ts, "eks."+iacRegion+".amazonaws.com", "GET",
		"/clusters/substrate-tf-eks/node-groups/workers", "", nil, "")
	if status != 200 || !strings.Contains(body, `"status":"ACTIVE"`) {
		t.Errorf("DescribeNodegroup: %d %s", status, body)
	}

	// The S3 gateway endpoint is a route to the S3 prefix list in the main route table (#1718).
	status, body = ec2Query(t, ts, "Action=DescribeVpcEndpoints&Filter.1.Name=service-name&Filter.1.Value.1=com.amazonaws."+iacRegion+".s3")
	endpointID := xmlElement(body, "vpcEndpointId")
	if status != 200 || endpointID == "" || xmlElement(body, "state") != "available" {
		t.Fatalf("DescribeVpcEndpoints: %d %s", status, body)
	}
	status, body = ec2Query(t, ts, "Action=DescribeRouteTables&Filter.1.Name=route.gateway-id&Filter.1.Value.1="+endpointID)
	if status != 200 || !strings.Contains(body, "<destinationPrefixListId>pl-") {
		t.Errorf("DescribeRouteTables: no route to the endpoint: %d %s", status, body)
	}
}

// assertTerraformInstanceRoot checks that the provider read the instance's root volume as its
// root_block_device, which it matches by the instance's rootDeviceName (#1786), and not as an
// ebs_block_device.
func assertTerraformInstanceRoot(t *testing.T, raw string) {
	t.Helper()
	type blockDevice struct {
		DeviceName string `json:"device_name"`
		VolumeID   string `json:"volume_id"`
		Encrypted  bool   `json:"encrypted"`
	}
	var state struct {
		Values struct {
			RootModule struct {
				Resources []struct {
					Address string `json:"address"`
					Values  struct {
						RootBlockDevice []blockDevice `json:"root_block_device"`
						EBSBlockDevice  []blockDevice `json:"ebs_block_device"`
					} `json:"values"`
				} `json:"resources"`
			} `json:"root_module"`
		} `json:"values"`
	}
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		t.Fatalf("decode state: %v", err)
	}
	for _, r := range state.Values.RootModule.Resources {
		if r.Address != "aws_instance.app" {
			continue
		}
		root := r.Values.RootBlockDevice
		if len(root) != 1 || !strings.HasPrefix(root[0].VolumeID, "vol-") ||
			root[0].DeviceName != "/dev/xvda" || !root[0].Encrypted {
			t.Errorf("aws_instance.app root_block_device = %+v, want one encrypted vol- at /dev/xvda", root)
		}
		if ebs := r.Values.EBSBlockDevice; len(ebs) != 0 {
			t.Errorf("aws_instance.app ebs_block_device = %+v, want none", ebs)
		}
		return
	}
	t.Errorf("state has no aws_instance.app")
}

// ec2Query sends one EC2 Query request, form-encoded, and returns the status and body.
func ec2Query(t *testing.T, ts *emulator.TestServer, form string) (int, string) {
	t.Helper()
	return awsCall(t, ts, "ec2."+iacRegion+".amazonaws.com", "POST", "/",
		"application/x-www-form-urlencoded", nil, form+"&Version=2016-11-15")
}

// xmlElement returns the text of the first element named name in body, or "".
func xmlElement(body, name string) string {
	_, rest, found := strings.Cut(body, "<"+name+">")
	if !found {
		return ""
	}
	text, _, _ := strings.Cut(rest, "<")
	return text
}
