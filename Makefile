CXX ?= g++
CXXFLAGS ?= -O3 -DNDEBUG
ZSTD_LIB ?= -lzstd
FLAGS = -isystem deps/simdjson $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -pthread -MMD -MP

all: build/firebase-big-uploader

build:
	mkdir -p $@

build/%.o: %.cpp | build
	$(CXX) $(FLAGS) -c $< -o $@

build/simdjson.o: deps/simdjson/simdjson.cpp | build
	$(CXX) $(FLAGS) -c $< -o $@

build/firebase-big-uploader: build/main.o build/gcs.o build/pipeline.o build/FirebaseReformat.o build/simdjson.o
	$(CXX) $(LDFLAGS) -pthread $^ $(ZSTD_LIB) -lz -o $@

-include build/*.d
