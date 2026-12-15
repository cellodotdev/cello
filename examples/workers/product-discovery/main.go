// Command product-discovery is a sample Cello worker for the product-discovery pipeline.
// Its single argument selects the stage it serves: fetch-products or extract-prices.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

const (
	fetchStage   = "fetch-products"
	extractStage = "extract-prices"

	fetchTimeout = 15 * time.Second
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(args) != 1 || (args[0] != fetchStage && args[0] != extractStage) {
		log.Error("usage: product-discovery fetch-products|extract-prices")
		return worker.ExitError
	}
	stage := args[0]
	url := os.Getenv("PRODUCTS_URL")
	if stage == fetchStage && url == "" {
		log.Error("PRODUCTS_URL is not set")
		return worker.ExitError
	}

	// Capacity 1 makes each extract pod take one batch at a time.
	return worker.Main(worker.Options{Capacity: 1, Logger: log}, func(w *worker.Worker) {
		switch stage {
		case fetchStage:
			worker.Register(w, fetchStage, fetchProducts(&http.Client{Timeout: fetchTimeout}, url))
		case extractStage:
			worker.Register(w, extractStage, extractPrices(log))
		}
	})
}
