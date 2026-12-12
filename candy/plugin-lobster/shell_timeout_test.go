package pluginlobster

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestRunTimeoutReportsOnlyTheTimeout: a command that outlives its timeout is killed with its
// group and reaped; the error names the timeout alone, because the reaped exit is the kill's
// own and a target already gone needs no kill.
func TestRunTimeoutReportsOnlyTheTimeout(t *testing.T) {
	_, _, code, err := localShell{}.Run(context.Background(), "sleep 30", nil, nil, "", 200*time.Millisecond)
	if err == nil {
		t.Fatal("a command that outlives its timeout must fail")
	}
	if code != -1 {
		t.Fatalf("exit code = %d, want -1", code)
	}
	if got, want := err.Error(), "timed out after 200ms"; got != want {
		t.Fatalf("error = %q, want exactly %q", got, want)
	}
}

// TestKillGoneTreatsAGoneTargetAsKilled: SIGKILL to a process that has already exited reports
// ESRCH, which killGone answers with nil; a kill that does reach its target succeeds too.
func TestKillGoneTreatsAGoneTargetAsKilled(t *testing.T) {
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	if err := killGone(cmd.Process.Pid); err != nil {
		t.Fatalf("killGone(exited pid) = %v, want nil", err)
	}
	live := exec.Command("sleep", "30")
	if err := live.Start(); err != nil {
		t.Fatal(err)
	}
	if err := killGone(live.Process.Pid); err != nil {
		t.Fatalf("killGone(live pid) = %v, want nil", err)
	}
	werr := live.Wait()
	if werr == nil || !strings.Contains(werr.Error(), "killed") {
		t.Fatalf("the live process was not killed: Wait = %v", werr)
	}
}
