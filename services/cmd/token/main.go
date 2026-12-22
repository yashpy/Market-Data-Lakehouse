// Command token mints a short-lived development token: token u-42
package main

import (
	"fmt"
	"os"
	"time"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/api"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: token <user_id>")
		os.Exit(2)
	}
	auth, err := api.NewAuth(os.Getenv("JWT_SECRET"))
	if err == nil {
		var tok string
		if tok, err = auth.Token(os.Args[1], time.Hour); err == nil {
			fmt.Println(tok)
			return
		}
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
