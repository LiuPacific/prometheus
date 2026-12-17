// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/common/model"
)

// MetricIndexes declares the optional indexes maintained by GeoStore.
type MetricIndexes struct {
	Spatial SpatialIndexConfig `yaml:"spatial"`
}

// SpatialIndexConfig selects the newest observation per series, a sliding
// time window or the complete retained history of one metric.
type SpatialIndexConfig struct {
	Scope  string `yaml:"scope"`
	Window string `yaml:"window,omitempty"`

	emptyWindow bool
}

// UnmarshalYAML distinguishes an explicitly empty window from an omitted
// window. Duration validation runs with the metric name available.
func (c *SpatialIndexConfig) UnmarshalYAML(unmarshal func(any) error) error {
	type plain SpatialIndexConfig
	if err := unmarshal((*plain)(c)); err != nil {
		return err
	}
	if c.Window == "" {
		var fields map[string]any
		if err := unmarshal(&fields); err != nil {
			return err
		}
		_, c.emptyWindow = fields["window"]
	}
	return nil
}

func (c SpatialIndexConfig) duration() (time.Duration, error) {
	switch c.Scope {
	case "latest", "all":
		if c.Window != "" || c.emptyWindow {
			return 0, fmt.Errorf("window is only allowed with scope window, got %q", c.Scope)
		}
		return 0, nil
	case "window":
		d, err := model.ParseDuration(c.Window)
		if err != nil || d <= 0 {
			return 0, fmt.Errorf("window must be a positive duration, got %q", c.Window)
		}
		return time.Duration(d), nil
	default:
		return 0, errors.New("scope must be latest, window or all")
	}
}
