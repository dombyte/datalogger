// Package config provides configuration loading and validation for the datalogger.
package config

import (
	"fmt"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/viper"
)

// Config is the root configuration structure.
type Config struct {
	Devices []Device `mapstructure:"devices"`
	Outputs []Output `mapstructure:"outputs"`
	// Lookups are named tables (integer code → text) that point expressions use as
	// `lookups.<name>[code]`. Viper lowercases the names.
	Lookups map[string]map[int]string `mapstructure:"lookups"`
}

// Device represents a device configuration.
type Device struct {
	Name         string        `mapstructure:"name"`
	Type         string        `mapstructure:"type"` // "modbus", "http" or "mqtt"
	PollInterval time.Duration `mapstructure:"poll_interval"`
	Timeout      time.Duration `mapstructure:"timeout"`
	// Modbus, HTTP and MQTT hold the settings of the device type; exactly the block
	// named by Type is set. An MQTT device has no poll_interval and timeout.
	Modbus *ModbusConfig `mapstructure:"modbus"`
	HTTP   *HTTPConfig   `mapstructure:"http"`
	MQTT   *MQTTSource   `mapstructure:"mqtt"`
	Points []Point       `mapstructure:"points"`
}

// Point represents a data point configuration.
type Point struct {
	Name         string  `mapstructure:"name"`
	Register     uint16  `mapstructure:"register"`      // Modbus: starting register address
	Count        uint16  `mapstructure:"count"`         // Modbus: number of registers to read
	Type         string  `mapstructure:"type"`          // Modbus or HTTP value type
	FunctionCode uint8   `mapstructure:"function_code"` // Modbus: 1, 2, 3 or 4
	ByteOrder    string  `mapstructure:"byte_order"`    // Modbus: overrides the device's
	JSONPath     string  `mapstructure:"json_path"`     // HTTP, MQTT: "main.temp"
	Topic        string  `mapstructure:"topic"`         // MQTT: overrides the device's
	Scale        float64 `mapstructure:"scale"`
	Offset       float64 `mapstructure:"offset"`
	Unit         string  `mapstructure:"unit"`
	// Expr is an optional expr-lang expression that replaces the value after scale and
	// offset; compiled at startup (internal/transform).
	Expr string `mapstructure:"expr"`
}

// ModbusConfig contains Modbus-specific configuration.
type ModbusConfig struct {
	// Address is "tcp://host:port" or "rtu:///dev/ttyUSB0".
	Address      string   `mapstructure:"address"`
	SlaveID      uint8    `mapstructure:"slave_id"`
	Speed        int      `mapstructure:"speed"`         // RTU only, default 19200
	DataBits     int      `mapstructure:"data_bits"`     // RTU only, default 8
	Parity       string   `mapstructure:"parity"`        // RTU only: "N" (default), "E", "O"
	StopBits     int      `mapstructure:"stop_bits"`     // RTU only, default 2 with N, else 1
	RegisterMode string   `mapstructure:"register_mode"` // "direct" or "range"
	Ranges       []string `mapstructure:"ranges"`        // e.g. ["3000-3011", "3012-3060"]
	// ByteOrder is the default byte order of the points: ABCD (default, high word
	// first), CDAB, BADC or DCBA.
	ByteOrder string `mapstructure:"byte_order"`
	// SharedConnection lets the tcp:// devices with the same address use one connection
	// (gateways that accept a single client); every one of them sets it.
	SharedConnection bool `mapstructure:"shared_connection"`
}

// HTTPConfig contains HTTP-specific configuration.
type HTTPConfig struct {
	Address      string            `mapstructure:"address"`
	Method       string            `mapstructure:"method"` // GET or POST
	Headers      map[string]string `mapstructure:"headers"`
	Body         string            `mapstructure:"body"`          // Raw body for POST
	ResponseType string            `mapstructure:"response_type"` // json or text
	Insecure     bool              `mapstructure:"insecure"`
}

// MQTTSource contains the broker an MQTT device is read from.
type MQTTSource struct {
	Address  string `mapstructure:"address"`
	Topic    string `mapstructure:"topic"`    // default topic of the points
	Username string `mapstructure:"username"` // Optional
	Password string `mapstructure:"password"` // Optional
	Insecure bool   `mapstructure:"insecure"`
}

// Output represents an output configuration.
type Output struct {
	Name       string   `mapstructure:"name"`
	Type       string   `mapstructure:"type"`        // influxdb, mqtt, csv, api, webhook
	BufferSize int      `mapstructure:"buffer_size"` // queued polls; 0 = default
	Devices    []string `mapstructure:"devices"`
	// ExcludePoints lists "device/point" names this output does not receive.
	ExcludePoints []string `mapstructure:"exclude_points"`
	// Spool keeps the polls on disk while the output does not take them (InfluxDB and
	// webhook only); nil is off.
	Spool *SpoolConfig `mapstructure:"spool"`
	// Influxdb, Mqtt, Csv, API and Webhook hold the settings of the output type; exactly
	// the block named by Type is set.
	Influxdb *InfluxdbConfig `mapstructure:"influxdb"`
	Mqtt     *MqttConfig     `mapstructure:"mqtt"`
	Csv      *CsvConfig      `mapstructure:"csv"`
	API      *APIConfig      `mapstructure:"api"`
	Webhook  *WebhookConfig  `mapstructure:"webhook"`
}

// SpoolConfig configures the store and forward of an output.
type SpoolConfig struct {
	Dir       string `mapstructure:"dir"`         // the file is <dir>/<output>.spool
	MaxSizeMB int    `mapstructure:"max_size_mb"` // 0 = default (100)
}

// InfluxdbConfig contains InfluxDB3-specific configuration.
type InfluxdbConfig struct {
	Address  string `mapstructure:"address"`
	Token    string `mapstructure:"token"`
	Database string `mapstructure:"database"`
	Insecure bool   `mapstructure:"insecure"`
	// Timeout bounds one write request; 0 = default (10 s).
	Timeout time.Duration `mapstructure:"timeout"`
	// NoSync lets InfluxDB answer before the write is in its WAL on disk.
	NoSync bool `mapstructure:"no_sync"`
	// BatchSize, BatchTimeout, MaxRetries and RetryDelay tune the writes; 0 = default.
	BatchSize    int           `mapstructure:"batch_size"`
	BatchTimeout time.Duration `mapstructure:"batch_timeout"`
	MaxRetries   int           `mapstructure:"max_retries"`
	RetryDelay   time.Duration `mapstructure:"retry_delay"`
}

// MqttConfig contains MQTT-specific configuration.
type MqttConfig struct {
	Address  string `mapstructure:"address"`
	ClientID string `mapstructure:"client_id"`
	Topic    string `mapstructure:"topic"` // Prefix: "datalogger"
	QoS      int    `mapstructure:"qos"`   // 0, 1, or 2
	Retain   bool   `mapstructure:"retain"`
	Username string `mapstructure:"username"` // Optional
	Password string `mapstructure:"password"` // Optional
	Insecure bool   `mapstructure:"insecure"`
	// DiscoveryPrefix turns on Home Assistant MQTT discovery ("homeassistant"); empty
	// is off.
	DiscoveryPrefix string `mapstructure:"discovery_prefix"`
}

// CsvConfig contains CSV-specific configuration.
type CsvConfig struct {
	FilePath string        `mapstructure:"file_path"`
	MaxAge   time.Duration `mapstructure:"max_age"` // Max age before rotation
	// MaxBackups is the number of rotated files to keep (0 = keep none, < 0 = keep all).
	MaxBackups int `mapstructure:"max_backups"`
}

// APIConfig contains the configuration of the HTTP API output.
type APIConfig struct {
	Listen string `mapstructure:"listen"` // host:port, ":8080" for all interfaces
	Token  string `mapstructure:"token"`  // Optional: required bearer token
}

// WebhookConfig contains the configuration of the webhook output.
type WebhookConfig struct {
	URL      string            `mapstructure:"url"`
	Method   string            `mapstructure:"method"` // POST (default) or PUT
	Headers  map[string]string `mapstructure:"headers"`
	Insecure bool              `mapstructure:"insecure"`
	// Timeout bounds one request; 0 = default (10 s).
	Timeout time.Duration `mapstructure:"timeout"`
	// MaxBatch, MaxRetries and RetryDelay tune the requests; 0 = default.
	MaxBatch   int           `mapstructure:"max_batch"`
	MaxRetries int           `mapstructure:"max_retries"`
	RetryDelay time.Duration `mapstructure:"retry_delay"`
}

// Load reads the configuration from a YAML file, fills in defaults and validates it.
// It uses its own viper instance and no environment overrides; secrets live in the
// (gitignored) config file.
func Load(path string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.SetConfigType("yaml")

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}

	var config Config
	// Unknown keys are an error: a typo such as max_backup would otherwise silently
	// fall back to a default (for max_backups: delete every rotated file).
	if err := v.Unmarshal(&config, viper.DecodeHook(decodeHook()),
		func(dc *mapstructure.DecoderConfig) { dc.ErrorUnused = true }); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}

	config.applyDefaults()
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}

	return &config, nil
}
