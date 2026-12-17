CXX ?= g++
CXXFLAGS ?= -O3 -DNDEBUG
ZSTD_LIB ?= -lzstd
AWS_CRT_PREFIX ?= /usr/local
AWS_CRT_LIBDIR ?= $(AWS_CRT_PREFIX)/lib
AWS_CRT_LIBS ?= -L$(AWS_CRT_LIBDIR) -Wl,--disable-new-dtags,-rpath,$(AWS_CRT_LIBDIR) -laws-crt-cpp -laws-c-common
FLAGS = -isystem deps/simdjson -isystem $(AWS_CRT_PREFIX)/include $(CPPFLAGS) $(CXXFLAGS) -std=c++20 -pthread -MMD -MP

all: build/firebase-big-uploader

build:
	mkdir -p $@

build/%.o: %.cpp | build
	$(CXX) $(FLAGS) -c $< -o $@

build/simdjson.o: deps/simdjson/simdjson.cpp | build
	$(CXX) $(FLAGS) -c $< -o $@

build/%.py: %.py | build
	cp $< $@

build/firebase-big-uploader: build/main.o build/gcs.o build/s3.o build/tracking.o build/pipeline.o build/failure_log.o build/FirebaseReformat.o build/simdjson.o | build/tracking.py build/export_bigquery.py
	$(CXX) $(LDFLAGS) -pthread $^ $(ZSTD_LIB) -lz $(AWS_CRT_LIBS) -o $@

-include build/*.d
