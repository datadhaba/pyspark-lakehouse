SEED ?= $(or $(GITHUB_USER),datadhaba)
.PHONY: setup data run check all clean
setup:   ## install the tools (needs Java 17 or 21)
	pip install -r requirements.txt
data:    ## make 5 days of files (seed = your GitHub username)
	python data/generate.py --seed $(SEED)
run:     ## run the lakehouse for every day
	python -m lakehouse.pipeline --all
check:   ## run the checks GitHub runs (1 to 2 minutes)
	pytest -q checks
all: data run check
clean:
	rm -rf data/landing data/lake spark-warehouse metastore_db derby.log .pytest_cache
