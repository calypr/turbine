package config

type Config struct {
	Server string `json:"server"` // IP address and port of the server

	Tes     TesConfig               `json:"tes"` // TES server configuration
	Engines map[string]EngineConfig `json:"engines"`

	S3 S3Config `json:"s3"` // Shared S3 credentials/endpoint for runners

	Database DatabaseConfig `json:"database"`
}

type TesConfig struct {
	Endpoint       string `json:"endpoint"`        // URL of the TES server
	RunnerEndpoint string `json:"runner_endpoint"` // Address the TES server from the runner's perspective
}

// S3Config carries the S3 access an S3-enabled runner (e.g. Nextflow) uses to
// resolve s3:// workflow URLs and inputs. Endpoint is the address the RUNNER
// uses to reach S3 (the container view, e.g. a docker bridge gateway or
// host.docker.internal). Region defaults to "us-east-1" when left empty.
type S3Config struct {
	AccessKey      string `json:"access_key"`
	SecretKey      string `json:"secret_key"`
	Region         string `json:"region"`
	Endpoint       string `json:"endpoint"`
	RunnerEndpoint string `json:"runner_endpoint"` // Address the runner container uses to reach S3, blank to default to Endpoint

	// OutputBucket is the S3 bucket the workflow output directory is copied to
	// on run completion. If empty, the runner does not declare a task output.
	OutputBucket string `json:"output_bucket"`
	// OutputPrefix is the S3 key prefix (inside OutputBucket) under which each
	// run's output directory is laid out: <OutputPrefix>/runs/<run_id>/.
	OutputPrefix string `json:"output_prefix"`
}

// RunOutputDir returns the s3:// directory a run's published outputs are copied
// to: "s3://<OutputBucket>/<OutputPrefix>/runs/<runID>/" (the prefix segment
// is omitted when empty). It returns "" when the output destination is
// unconfigured (no bucket) or runID is empty. This is the single source of
// truth for the output location so the dispatch side (the runner's TES task
// output declaration) and the reporting side (WES GetRunLog) always agree.
func (c S3Config) RunOutputDir(runID string) string {
	if c.OutputBucket == "" || runID == "" {
		return ""
	}
	dir := "s3://" + c.OutputBucket
	if c.OutputPrefix != "" {
		dir += "/" + c.OutputPrefix
	}
	return dir + "/runs/" + runID + "/"
}

// RunWorkDir returns the s3:// directory Nextflow's own -work-dir uses for a
// run: "s3://<OutputBucket>/<OutputPrefix>/work/<runID>/" (the prefix segment
// is omitted when empty). It returns "" when the output destination is
// unconfigured (no bucket) or runID is empty, same as RunOutputDir. Kept under
// a "work/" prefix distinct from RunOutputDir's "runs/" so Nextflow's
// per-task scratch files never land under the published output tree.
func (c S3Config) RunWorkDir(runID string) string {
	if c.OutputBucket == "" || runID == "" {
		return ""
	}
	dir := "s3://" + c.OutputBucket
	if c.OutputPrefix != "" {
		dir += "/" + c.OutputPrefix
	}
	return dir + "/work/" + runID + "/"
}

type EngineConfig struct {
	Version   string           `json:"version"`
	Nextflow  *NextflowConfig  `json:"nextflow"`
	Snakemake *SnakemakeConfig `json:"snakemake"`
	Galaxy    *GalaxyConfig    `json:"galaxy"`
	Cromwell  *CromwellConfig  `json:"cromwell"`
	Sprocket  *SprocketConfig  `json:"sprocket"`
	Toil      *ToilConfig      `json:"toil"`
	Proxy     *ProxyConfig     `json:"proxy"`
}

type NextflowConfig struct {
	Image string `json:"image"`
}

type SnakemakeConfig struct {
	Image string `json:"image"`
}

type GalaxyConfig struct {
	Server string `json:"server"`
}

type CromwellConfig struct {
	Server string `json:"server"`
}

type SprocketConfig struct {
	Image string `json:"image"`
}

type ToilConfig struct {
	Image string `json:"image"`
}

type ProxyConfig struct {
	Server string `json:"server"`
}

type DatabaseConfig struct {
	Memory   *MemoryConfig   `json:"memory"`
	Postgres *PostgresConfig `json:"postgres"`
}

type MemoryConfig struct {
}

type PostgresConfig struct {
	DSN string `json:"dsn"`
}
