// Command pilot-server runs the local allocation HTTP service.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"

	"example.com/service-pilot/s06"
	"example.com/service-pilot/s06/internal/api"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	load := flag.String("load", "", "optional InitialDoc JSON file (e.g. task/sample.json) to load at startup")
	flag.Parse()

	eng := pilot.NewEngine()
	if *load != "" {
		raw, err := os.ReadFile(*load)
		if err != nil {
			log.Fatalf("read load file: %v", err)
		}
		var doc pilot.InitialDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			log.Fatalf("parse load file: %v", err)
		}
		rec, err := eng.Reset(doc)
		if err != nil {
			log.Fatalf("load initial document: %v", err)
		}
		log.Printf("loaded %d orders / %d slots as batch %s (groups=%d)",
			len(doc.Orders), len(eng.State().Slots), rec.BatchID, rec.GroupsTotal)
	}

	srv := api.New(eng)
	if err := srv.ListenAndServe(*addr); err != nil {
		log.Fatalf("server: %v", err)
	}
}
