package remotewrite

import (
	"fmt"
	"testing"
)

// TestCanonicalEncoding diffs the hand-rolled encoder against the generated,
// canonical prompb types. The expected hex was produced by marshalling the same
// messages with github.com/prometheus/prometheus/prompb in a throwaway module,
// so that dependency stays out of this one -- 255 modules in its graph against
// the 18 this project has. To regenerate, build the same WriteRequests with
// prompb and print "%x" of req.Marshal().
//
// This is what makes hand-encoding defensible: the output is provably identical
// to the reference implementation rather than merely to my reading of the
// schema. It earned its keep immediately by catching proto3 field presence,
// which the first version of the encoder did not implement -- that output was
// wire-compatible but not minimal, and the excess landed on exactly the zero
// values that dominate this plant's data.
func TestCanonicalEncoding(t *testing.T) {
	cases := []struct {
		name   string
		series []timeSeries
		want   string
	}{
		{"minimal", []timeSeries{{
			labels:  []wireLabel{{name: "__name__", value: "up"}},
			samples: []sample{{value: 1, millis: 2}},
		}}, "0a1d0a0e0a085f5f6e616d655f5f12027570120b09000000000000f03f1002"},

		{"plant", []timeSeries{{
			labels: []wireLabel{
				{name: "__name__", value: "klima_heatpump_temperature_celsius"},
				{name: "heatpump", value: "wp1"},
				{name: "instance", value: "sysworxx"},
				{name: "port", value: "inlet"},
			},
			samples: []sample{
				{value: 42.7, millis: 1785495875324},
				{value: -0.125, millis: 1785495876324},
			},
		}, {
			labels:  []wireLabel{{name: "__name__", value: "klima_scan_cycles_total"}},
			samples: []sample{{value: 4096, millis: 1785495875324}},
		}}, "0a8a010a2e0a085f5f6e616d655f5f12226b6c696d615f6865617470756d705f74656d70657261747572655f63656c736975730a0f0a086865617470756d7012037770310a140a08696e7374616e63651208737973776f7278780a0d0a04706f72741205696e6c65741210099a9999999959454010fcdde3befb33121009000000000000c0bf10e4e5e3befb330a370a230a085f5f6e616d655f5f12176b6c696d615f7363616e5f6379636c65735f746f74616c121009000000000000b04010fcdde3befb33"},

		{"edges", []timeSeries{{
			labels:  []wireLabel{{name: "__name__", value: "m"}, {name: "empty", value: ""}},
			samples: []sample{{value: 0, millis: 0}, {value: 1e18, millis: 1 << 40}},
		}}, "0a2c0a0d0a085f5f6e616d655f5f12016d0a070a05656d707479120012100900c84e676dc1ab4310808080808020"},
	}

	for _, tc := range cases {
		got := fmt.Sprintf("%x", marshalWriteRequest(tc.series))
		if got != tc.want {
			t.Errorf("%s: encoding differs from prompb\n got %s\nwant %s", tc.name, got, tc.want)
		} else {
			t.Logf("%s: %d bytes, byte-identical to prompb", tc.name, len(got)/2)
		}
	}
}
