package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

type product struct {
	Title    string    `json:"title"`
	Variants []variant `json:"variants"`
}

type variant struct {
	Title     string `json:"title"`
	Price     string `json:"price"` // Shopify sends prices as strings, e.g. "55.00"
	Available bool   `json:"available"`
}

type variantPrice struct {
	Variant string `json:"variant"`
	Price   string `json:"price"`
}

type productPrices struct {
	Title  string         `json:"title"`
	Prices []variantPrice `json:"prices"`
}

// fetchProducts returns the products of a Shopify products.json endpoint as a JSON array,
// which the next stage fans out. Decoding into product drops the bulky fields (body_html, images),
// keeping the output far below the protocol's 1 MiB limit.
func fetchProducts(client *http.Client, url string) func(context.Context, json.RawMessage) ([]product, error) {
	return func(ctx context.Context, _ json.RawMessage) ([]product, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) //nolint:gosec // G704: the URL is operator configuration (PRODUCTS_URL), not request input
		if err != nil {
			return nil, fmt.Errorf("fetch products: %w", err)
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req) //nolint:gosec // G704: the URL is operator configuration (PRODUCTS_URL), not request input
		if err != nil {
			return nil, fmt.Errorf("fetch products: %w", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("fetch products: status %d", resp.StatusCode)
		}
		var body struct {
			Products []product `json:"products"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return nil, fmt.Errorf("fetch products: decode: %w", err)
		}
		if body.Products == nil {
			body.Products = []product{}
		}
		return body.Products, nil
	}
}

// extractPrices logs each product's title with the prices of its available variants.
func extractPrices(log *slog.Logger) func(context.Context, []product) ([]productPrices, error) {
	return func(ctx context.Context, products []product) ([]productPrices, error) {
		t, _ := worker.TaskFromContext(ctx)
		out := make([]productPrices, 0, len(products))
		for _, p := range products {
			prices := []variantPrice{}
			for _, v := range p.Variants {
				if v.Available {
					prices = append(prices, variantPrice{Variant: v.Title, Price: v.Price})
				}
			}
			log.Info("product prices", "title", p.Title, "prices", prices, "task", t.ID)
			out = append(out, productPrices{Title: p.Title, Prices: prices})
		}
		return out, nil
	}
}
