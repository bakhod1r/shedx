MODULES := . $(sort $(dir $(wildcard adapter/*/go.mod)))

.PHONY: check fmt vet test bench tidy

check: fmt vet test

fmt:
	@for m in $(MODULES); do \
		out=$$(cd $$m && gofmt -l .); \
		if [ -n "$$out" ]; then echo "gofmt needed in $$m:"; echo "$$out"; exit 1; fi; \
	done

vet:
	@for m in $(MODULES); do echo "vet $$m"; (cd $$m && go vet ./...) || exit 1; done

test:
	@for m in $(MODULES); do echo "test $$m"; (cd $$m && go test -race -count=1 ./...) || exit 1; done

bench:
	go test -run '^$$' -bench . -benchmem .

tidy:
	@for m in $(MODULES); do echo "tidy $$m"; (cd $$m && go mod tidy) || exit 1; done
