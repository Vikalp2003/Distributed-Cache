package main

import (
	"distributed-cache/internal/server"
	"distributed-cache/internal/store"
	"log"
	"time"
)

func main(){
	st := store.New()

	go func ()  {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C{
			st.CleanUpExpire()
		}	
	}()

	
	srv := server.New(":6380", st)
	if err := srv.Start(); err!=nil{
		log.Fatal(err)
	}
}
