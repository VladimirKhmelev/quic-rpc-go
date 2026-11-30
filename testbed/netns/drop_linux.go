//go:build linux

package netns

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// ArmSingleResponseDrop drops the first large server packet on the
// benchmark port. The rule lives in the private router namespace. The
// one-packet bucket refills only after an hour, well beyond a trace run.
func ArmSingleResponseDrop(ctx context.Context, protocol string, port uint16) error {
	if protocol != "tcp" && protocol != "udp" {
		return fmt.Errorf("unsupported trace protocol %q", protocol)
	}
	rules := fmt.Sprintf(`add table ip qrpc_trace
add counter ip qrpc_trace dropped
add chain ip qrpc_trace forward { type filter hook forward priority 0; policy accept; }
add rule ip qrpc_trace forward ip saddr %s ip daddr %s %s sport %d ip length >= 1200 limit rate 1/hour burst 1 packets counter name dropped drop
`, ServerAddr, ClientAddr, protocol, port)
	cmd := Command(ctx, Router, "nft", "-f", "-")
	cmd.Stdin = strings.NewReader(rules)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("arm loss in router: %w: %s", err, out)
	}
	return nil
}

// ResponseDrops reads the counter of a previously armed rule.
func ResponseDrops(ctx context.Context) (uint64, error) {
	out, err := Command(ctx, Router, "nft", "-j", "list", "counter", "ip", "qrpc_trace", "dropped").CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("read router loss counter: %w: %s", err, out)
	}
	var data struct {
		Objects []struct {
			Counter *struct {
				Name    string
				Packets uint64
			}
		} `json:"nftables"`
	}
	if err := json.Unmarshal(out, &data); err != nil {
		return 0, err
	}
	for _, obj := range data.Objects {
		if obj.Counter != nil && obj.Counter.Name == "dropped" {
			return obj.Counter.Packets, nil
		}
	}
	return 0, fmt.Errorf("nft did not report the dropped counter")
}
