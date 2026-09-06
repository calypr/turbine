package config

type Config struct {
	Server    string                  `json:"server"`     // IP address and port of the server
	TesServer string                  `json:"tes_server"` // URL of the TES server
	Engines   map[string]EngineConfig `json:"engines"`
}

type EngineConfig struct {
	Version   string           `json:"version"`
	Nextflow  *NextflowConfig  `json:"nextflow"`
	Snakemake *SnakemakeConfig `json:"snakemake"`
	Galaxy    *GalaxyConfig    `json:"galaxy"`
	Cromwell  *CromwellConfig  `json:"cromwell"`
	Sprocket  *SprocketConfig  `json:"sprocket"`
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

type ProxyConfig struct {
	Server string `json:"server"`
}
