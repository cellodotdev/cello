// Command email is a sample Cello worker for the customer-email pipeline.
// Its single argument selects the stage it serves: fetch-template or send-email.
package main

import (
	"log/slog"
	"os"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

const (
	templateStage = "fetch-template"
	sendStage     = "send-email"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(args) != 1 || (args[0] != templateStage && args[0] != sendStage) {
		log.Error("usage: email fetch-template|send-email")
		return worker.ExitError
	}
	stage := args[0]

	return worker.Main(worker.Options{Capacity: 4, Logger: log}, func(w *worker.Worker) {
		switch stage {
		case templateStage:
			worker.Register(w, templateStage, fetchTemplate(builtinTemplates()))
		case sendStage:
			worker.Register(w, sendStage, sendEmail(log))
		}
	})
}
