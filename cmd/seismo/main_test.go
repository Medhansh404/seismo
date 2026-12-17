package main

import (
	"reflect"
	"testing"
)

func TestResolveArgs(t *testing.T) {
	cases := []struct {
		name         string
		args         []string
		explorer     bool
		wantArgs     []string
		wantExplorer bool
	}{
		{
			name:         "double_click_no_args_launches_ui_open",
			args:         nil,
			explorer:     true,
			wantArgs:     []string{"ui", "--open"},
			wantExplorer: true,
		},
		{
			name:         "terminal_no_args_keeps_cli_help",
			args:         nil,
			explorer:     false,
			wantArgs:     nil,
			wantExplorer: false,
		},
		{
			name:         "explicit_subcommand_preserved_in_explorer",
			args:         []string{"triage"},
			explorer:     true,
			wantArgs:     []string{"triage"},
			wantExplorer: false,
		},
		{
			name:         "explicit_ui_in_terminal",
			args:         []string{"ui"},
			explorer:     false,
			wantArgs:     []string{"ui"},
			wantExplorer: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotArgs, gotExplorer := resolveArgs(tc.args, tc.explorer)
			if !reflect.DeepEqual(gotArgs, tc.wantArgs) || gotExplorer != tc.wantExplorer {
				t.Fatalf("resolveArgs(%v, %v) = (%v, %v), want (%v, %v)",
					tc.args, tc.explorer, gotArgs, gotExplorer, tc.wantArgs, tc.wantExplorer)
			}
		})
	}
}
