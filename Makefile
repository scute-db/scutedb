.PHONY: all test race vet fmt lint bench demo fuzz clean

all: fmt vet test

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

bench:
	go test -bench=. -benchmem ./...

demo:
	@echo "step 0x01 experiments:"
	@echo "  make demo-scan   make demo-update   make demo-race   make demo-crash"
	@echo "step 0x02:"
	@echo "  make demo-pages  make demo-header"

demo-scan:
	go run ./cmd/scutedb-demo scan

demo-update:
	go run ./cmd/scutedb-demo update

demo-race:
	go run -race ./cmd/scutedb-demo race

demo-crash:
	go run ./cmd/scutedb-demo crash

demo-pages:
	go run ./cmd/scutedb-demo pages

demo-header:
	go run ./cmd/scutedb-demo header

hexdump: demo-pages
	hexdump -C /tmp/scutedb-pages.db | head -20

clean:
	go clean ./...
	rm -f /tmp/scutedb-pages.db

demo-encode:
	go run ./cmd/scutedb-demo encode

fuzz:
	go test ./internal/codec/ -run=XXX -fuzz=FuzzValueRoundTrip -fuzztime=30s
	go test ./internal/codec/ -run=XXX -fuzz=FuzzKeyOrderingInt64 -fuzztime=30s
	go test ./internal/codec/ -run=XXX -fuzz=FuzzDecoderNeverPanics -fuzztime=30s
	go test ./internal/nodepage/ -run=XXX -fuzz=FuzzEditsKeepTheNodeValid -fuzztime=30s
	go test ./internal/bufpool/ -run=XXX -fuzz=FuzzPoolAgreesWithAModel -fuzztime=30s
	go test ./internal/disktree/ -run=XXX -fuzz=FuzzTreeMatchesAMap -fuzztime=30s
	go test ./internal/disktree/ -run=XXX -fuzz=FuzzCorruptPagesNeverPanic -fuzztime=30s
	go test ./internal/bufpool/ -run=XXX -fuzz=FuzzMiniTransactionsAgreeWithAModel -fuzztime=30s
	go test ./internal/record/ -run=XXX -fuzz='^FuzzDecodeNeverPanicsAndAcceptsOnlyCanonicalRows$$' -fuzztime=30s
	go test ./internal/record/ -run=XXX -fuzz='^FuzzDecodeKeyNeverPanicsAndIsStable$$' -fuzztime=30s
	go test ./internal/catalog/ -run=XXX -fuzz='^FuzzCatalogDecodeNeverPanicsAndIsCanonical$$' -fuzztime=30s
	go test ./internal/heap/ -run=XXX -fuzz=FuzzSlottedPageValidateNeverPanics -fuzztime=30s
	go test ./internal/heap/ -run=XXX -fuzz=FuzzHeapMatchesAMap -fuzztime=30s
	go test ./internal/table/ -run=XXX -fuzz='^FuzzTableAgreesWithAMap$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzCatalogChunksDecodeOnlyCanonicalInput$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzOpenNeverPanicsOnADamagedFile$$' -fuzztime=30s
	go test ./internal/bitmap/ -run=XXX -fuzz='^FuzzDecodeNeverPanicsAndAcceptsOnlyCanonicalBytes$$' -fuzztime=30s -fuzzminimizetime=5s
	go test ./internal/bitmap/ -run=XXX -fuzz='^FuzzOperationsMatchAMapModel$$' -fuzztime=30s -fuzzminimizetime=5s
	go test ./internal/table/ -run=XXX -fuzz='^FuzzMatchAgreesWithAFullScan$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzOpenWithBitmapIndexesNeverPanics$$' -fuzztime=30s
	go test ./internal/exec/ -run=XXX -fuzz='^FuzzPlansAgreeWithABruteForceFilter$$' -fuzztime=30s
	go test ./internal/page/ -run=XXX -fuzz='^FuzzTornPagesNeverPassTheirChecksum$$' -fuzztime=30s
	go test ./internal/page/ -run=XXX -fuzz='^FuzzVerifyNeverPanicsAndCatchesEverySingleBitFlip$$' -fuzztime=30s
	go test ./internal/pagestore/ -run=XXX -fuzz='^FuzzOpenNeverPanicsOnArbitraryBytes$$' -fuzztime=30s
	go test ./internal/pagestore/ -run=XXX -fuzz='^FuzzDiskImageAgreesWithTheStore$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzAnyCrashReopensTheDatabaseWithExactlyItsCommittedWork$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzOpenNeverPanicsOnADamagedFileWithAValidChecksum$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzOpenWithBitmapIndexesNeverPanicsWithAValidChecksum$$' -fuzztime=30s
	go test ./internal/bufpool/ -run=XXX -fuzz='^FuzzDecodeLogRecordNeverPanicsAndRoundTrips$$' -fuzztime=30s -fuzzminimizetime=5s
	go test ./internal/recovery/ -run=XXX -fuzz='^FuzzCheckpointRecordsNeverPanicAndRoundTrip$$' -fuzztime=30s
	go test ./internal/db/ -run=XXX -fuzz='^FuzzOpenNeverPanicsOnADamagedLog$$' -fuzztime=30s

demo-nulls:
	go run ./cmd/scutedb-demo nulls

demo-align:
	go run ./cmd/scutedb-demo align

demo-btree:
	go run ./cmd/scutedb-demo btree

demo-range:
	go run ./cmd/scutedb-demo range

demo-delete:
	go run ./cmd/scutedb-demo delete

demo-nodepage:
	go run ./cmd/scutedb-demo nodepage

demo-pagestore:
	go build -o /tmp/scutedb-demo ./cmd/scutedb-demo && /tmp/scutedb-demo pagestore

demo-bufpool:
	go run ./cmd/scutedb-demo bufpool

demo-latch:
	go run ./cmd/scutedb-demo latch

demo-crabbing:
	go run ./cmd/scutedb-demo crabbing

demo-record:
	go run ./cmd/scutedb-demo record

demo-heap:
	go run ./cmd/scutedb-demo heap

demo-index:
	go run ./cmd/scutedb-demo index

demo-bitmap:
	go run ./cmd/scutedb-demo bitmap

demo-query:
	go run ./cmd/scutedb-demo query

demo-durability:
	go run ./cmd/scutedb-demo durability

demo-wal:
	go run ./cmd/scutedb-demo wal
