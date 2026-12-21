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

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"
)

func runLogLevelCommand(args []string, output io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: log-level get | log-level set <0..6> [--ttl=30m]")
	}
	fs := flag.NewFlagSet("log-level", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", observability.DefaultControlSocket, "Unix socket path")
	ttl := fs.Duration("ttl", 30*time.Minute, "temporary verbosity duration")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var (
		response observability.LogControlResponse
		err      error
	)
	switch args[0] {
	case "get":
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return fmt.Errorf("get accepts no positional arguments")
		}
		response, err = observability.GetLogLevel(ctx, *socket)
	case "set":
		if len(args) < 2 {
			return fmt.Errorf("set requires a verbosity between 0 and 6")
		}
		verbosity, parseErr := strconv.Atoi(args[1])
		if parseErr != nil {
			return fmt.Errorf("parse verbosity: %w", parseErr)
		}
		if err := fs.Parse(args[2:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return fmt.Errorf("unexpected arguments: %v", fs.Args())
		}
		response, err = observability.SetLogLevel(ctx, *socket, verbosity, *ttl)
	default:
		return fmt.Errorf("unknown operation %q", args[0])
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(response)
}

func runChannelViewCommand(args []string, output io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: channel-view get")
	}
	if args[0] != "get" {
		return fmt.Errorf("unknown operation %q", args[0])
	}
	fs := flag.NewFlagSet("channel-view", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", observability.DefaultControlSocket, "Unix socket path")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("get accepts no positional arguments")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	return observability.GetChannelView(ctx, *socket, output)
}
