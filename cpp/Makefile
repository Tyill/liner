CPP             = g++
RM              = rm -f
CPPFLAGS        = -Wall -I. -O2 -std=c++17 -g -Wno-write-strings
LDFLAGS         = -L ../target/release -lliner_broker
SOURCES         = $(wildcard *.cpp)
TARGETS         = $(SOURCES:%.cpp=%)

all: ${TARGETS}

clean:
	${RM} *.obj *~* ${TARGETS}

${TARGETS}: %: %.cpp liner_broker.h ../include/liner.h
	${CPP} ${CPPFLAGS} -o $@ $< ${LDFLAGS}