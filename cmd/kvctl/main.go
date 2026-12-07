// Command kvctl talks to a raftkv cluster.
//
//	kvctl -config cluster.json put KEY VALUE
//	kvctl -config cluster.json get KEY
//	kvctl -config cluster.json delete KEY
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Cletches/raftkv/internal/config"
	"github.com/Cletches/raftkv/internal/kv"
)

func main() {
	cfgPath := flag.String("config", "cluster.json", "cluster config file")
	timeout := flag.Duration("timeout", 10*time.Second, "give up after this long")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: kvctl [-config FILE] [-timeout D] put KEY VALUE | get KEY | delete KEY")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) < 2 {
		flag.Usage()
		os.Exit(2)
	}

	cluster, err := config.Load(*cfgPath)
	if err != nil {
		fail(err)
	}
	cl := kv.NewClient(cluster.Nodes)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch {
	case args[0] == "put" && len(args) == 3:
		err = cl.Put(ctx, args[1], []byte(args[2]))
		if err == nil {
			fmt.Println("OK")
		}
	case args[0] == "get" && len(args) == 2:
		var v []byte
		var found bool
		v, found, err = cl.Get(ctx, args[1])
		if err == nil {
			if !found {
				fmt.Fprintln(os.Stderr, "(not found)")
				os.Exit(1)
			}
			fmt.Println(string(v))
		}
	case args[0] == "delete" && len(args) == 2:
		err = cl.Delete(ctx, args[1])
		if err == nil {
			fmt.Println("OK")
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "kvctl:", err)
	os.Exit(1)
}
