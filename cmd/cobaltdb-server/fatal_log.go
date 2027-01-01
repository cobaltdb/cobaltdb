package main

import (
	"fmt"
	"log"
	"os"
	"sync/atomic"

	cblogger "github.com/cobaltdb/cobaltdb/pkg/logger"
)

// stdlibLogger is the "stdlib" component logger configureServerLogging
// installed (nil before it runs).
var stdlibLogger atomic.Pointer[cblogger.Logger]

// exitProcess is os.Exit (a variable for tests).
var exitProcess = os.Exit

// fatalf logs a startup failure at ERROR and exits 1. log.Fatalf went
// through the standard library writer, which logs at INFO, so operators
// alerting on ERROR missed a server that failed to start.
func fatalf(format string, args ...interface{}) {
	errorf(format, args...)
	exitProcess(1)
}

// errorf logs an error through the server's stdlib component logger, or
// through the standard library before logging is configured.
func errorf(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	if l := stdlibLogger.Load(); l != nil {
		l.Error(msg)
		return
	}
	log.Print(msg) // #nosec G706 -- the server's own startup error, logged before logging is configured.
}
