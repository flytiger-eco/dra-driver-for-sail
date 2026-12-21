/*
Copyright 2026 flytiger.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package query

import (
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"

	"sigs.k8s.io/yaml"
)

func render(format string, out io.Writer, value any) error {
	switch format {
	case "json":
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(value); err != nil {
			return fmt.Errorf("write JSON output: %w", err)
		}
		return nil
	case "yaml":
		data, err := yaml.Marshal(value)
		if err != nil {
			return fmt.Errorf("encode YAML output: %w", err)
		}
		if _, err := out.Write(data); err != nil {
			return fmt.Errorf("write YAML output: %w", err)
		}
		return nil
	case "table":
		return renderTable(out, value)
	default:
		return fmt.Errorf("unsupported output %q", format)
	}
}

func renderTable(out io.Writer, value any) error {
	writer := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	switch view := value.(type) {
	case DomainList:
		fmt.Fprintln(writer, "NAMESPACE\tNAME\tDRIVER\tBINDINGS\tPODS")
		for _, item := range view.Items {
			fmt.Fprintf(writer, "%s\t%s\t%s\t%d\t%d\n", item.Namespace, item.Name, item.Driver, item.Bindings, item.Pods)
		}
	case DomainDetail:
		fmt.Fprintln(writer, "HYPERNODE\tDRIVER\tCHANNEL\tPOD\tNODE\tPHASE\tSTATE")
		for _, channel := range view.Channels {
			if len(channel.Pods) == 0 {
				fmt.Fprintf(writer, "%s\t%s\t%s\t-\t-\t-\t%s\n", channel.Hypernode, channel.Driver, channel.Channel, channel.State)
				continue
			}
			for _, pod := range channel.Pods {
				fmt.Fprintf(writer, "%s\t%s\t%s\t%s/%s\t%s\t%s\t%s\n", channel.Hypernode, channel.Driver, channel.Channel, pod.Namespace, pod.Name, emptyDash(pod.Node), emptyDash(pod.Phase), channel.State)
			}
		}
		for _, pod := range view.PendingPods {
			fmt.Fprintf(writer, "-\t%s\t-\t%s/%s\t%s\t%s\t%s\n", view.Driver, pod.Namespace, pod.Name, emptyDash(pod.Node), emptyDash(pod.Phase), pod.Issue)
		}
		for _, pod := range view.UnresolvedPods {
			fmt.Fprintf(writer, "-\t%s\t-\t%s/%s\t%s\t%s\t%s\n", view.Driver, pod.Namespace, pod.Name, emptyDash(pod.Node), emptyDash(pod.Phase), pod.Issue)
		}
	case ChannelsList:
		if len(view.Items) == 0 {
			fmt.Fprintln(writer, "No hypernodes or Channel allocations found.")
		}
		for _, item := range view.Items {
			if err := renderTable(writer, item); err != nil {
				return err
			}
			fmt.Fprintln(writer)
		}
	case ChannelsView:
		fmt.Fprintln(writer, "HYPERNODE\tNODES\tDYNAMIC\tREADY\tSTATUS\tSCOPE")
		fmt.Fprintf(writer, "%s\t%d\t%d/%d\t%d/%d\t%s\t%s\n\n", view.Hypernode, view.Nodes, view.Dynamic, view.Nodes, view.Ready, view.Nodes, view.Status, view.Scope)
		fmt.Fprintln(writer, "HYPERNODE\tCHANNEL\tDRIVER\tCOMPUTEDOMAIN\tPOD\tNODE\tPHASE\tSTATE")
		for _, channel := range view.Channels {
			if len(channel.Pods) == 0 {
				fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t-\t-\t-\t%s\n", channel.Hypernode, channel.Channel, channel.Driver, channel.ComputeDomain, channel.State)
				continue
			}
			for _, pod := range channel.Pods {
				fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s/%s\t%s\t%s\t%s\n", channel.Hypernode, channel.Channel, channel.Driver, channel.ComputeDomain, pod.Namespace, pod.Name, emptyDash(pod.Node), emptyDash(pod.Phase), channel.State)
			}
		}
	default:
		return fmt.Errorf("table output is not implemented for %T", value)
	}
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("write table output: %w", err)
	}
	return nil
}

func emptyDash(value string) string {
	if value == "" {
		return "-"
	}
	return value
}
