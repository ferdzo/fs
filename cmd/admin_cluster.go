package cmd

import (
	"context"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func newAdminClusterCommand(opts *adminOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Inspect cluster Raft and peer status",
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newAdminClusterStatusCommand(opts))
	cmd.AddCommand(newAdminClusterHealCommand(opts))
	return cmd
}

func newAdminClusterHealCommand(opts *adminOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "heal",
		Short: "Trigger a bounded cluster-wide shard heal pass on the Raft leader",
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := newAdminAPIClient(opts, true)
			if err != nil {
				return err
			}
			report, err := client.ClusterHeal(context.Background())
			if err != nil {
				return err
			}
			if opts.JSON {
				return writeJSON(cmd.OutOrStdout(), report)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(),
				"heal (%s): checked=%d healthy=%d healed=%d unrecoverable=%d errors=%d duration=%dms\n",
				report.Scope, report.Checked, report.Healthy, report.Healed, report.Unrecoverable, report.Errors, report.DurationMs)
			return err
		},
	}
}

func newAdminClusterStatusCommand(opts *adminOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show leader-scoped Raft leadership, indices, and peer status",
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := newAdminAPIClient(opts, true)
			if err != nil {
				return err
			}
			status, err := client.ClusterStatus(context.Background())
			if err != nil {
				return err
			}
			if opts.JSON {
				return writeJSON(cmd.OutOrStdout(), status)
			}

			out := cmd.OutOrStdout()
			if !status.Enabled {
				_, err := fmt.Fprintln(out, "cluster: disabled (standalone mode)")
				return err
			}
			scope := status.Scope
			if scope == "" {
				scope = "leader"
			}
			fmt.Fprintf(out, "scope: %s (leader-only view; follower requests forward to leader)\n", scope)
			fmt.Fprintf(out, "node: %s (%s)\n", status.NodeID, status.State)
			fmt.Fprintf(out, "leader: %s (%s)\n", status.LeaderID, status.LeaderAddr)
			fmt.Fprintf(out, "raft: commit=%d dispatched=%d fsm_applied=%d\n", status.CommitIndex, status.AppliedIndex, status.FSMAppliedIndex)
			if status.DataShards > 0 || status.ParityShards > 0 {
				fmt.Fprintf(out, "erasure: K=%d M=%d\n", status.DataShards, status.ParityShards)
			}
			if status.Fault != "" {
				fmt.Fprintf(out, "fault: %s\n", status.Fault)
			}
			if len(status.Peers) > 0 {
				fmt.Fprintln(out)
				tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
				fmt.Fprintln(tw, "ID\tROLE\tRAFT\tHTTP")
				for _, p := range status.Peers {
					role := "follower"
					if p.IsLeader {
						role = "leader"
					}
					if p.IsSelf {
						role += " (self)"
					}
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", p.ID, role, p.RaftAddr, p.HTTPAddr)
				}
				if err := tw.Flush(); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
