.PHONY: data run test all
data:
	python src/generate_data.py
run:
	python src/pipeline.py
test:
	python -m pytest tests/ -v
all: data run test
