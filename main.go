// Command alertengine watches market data and alerts each trader exactly once.
package main

import (
	"os"

	"alertengine/cmd"
)

func main() {
	os.Exit(cmd.Execute())
}
