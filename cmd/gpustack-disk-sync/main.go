// Command gpustack-disk-sync runs only in the trusted, read-only disk sidecar.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

func main() {
	if len(os.Args) != 2 {
		os.Exit(2)
	}
	switch os.Args[1] {
	case "wait":
		done := make(chan os.Signal, 1)
		signal.Notify(done, syscall.SIGTERM, syscall.SIGINT)
		<-done
	case "flush":
		var l systemdisk.Launch
		if json.Unmarshal([]byte(os.Getenv("DISK_LAUNCH")), &l) != nil ||
			systemdisk.CheckFilesystem("/disk", false) != nil || systemdisk.Flush("/disk", l) != nil {
			os.Exit(1)
		}
		fmt.Print(l.Run + ":" + l.ClaimUID)
	default:
		os.Exit(2)
	}
}
