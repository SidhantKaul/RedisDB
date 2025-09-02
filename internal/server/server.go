package server

import (
	"RedisDB/internal/resp"
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

type comm struct {
	command    resp.Command
	connection *net.Conn
}

type subscriber struct {
	respChan   chan string
	connection *net.Conn
	done       chan struct{}
}

type infopackage struct {
	connection *net.Conn
	command    *resp.Command
}

type server struct {
	clientinfo         chan infopackage
	db                 *DB
	dblock             sync.Mutex
	aofhandler         *AOFHandler
	subscribers        map[*net.Conn]map[string]*subscriber
	channelSubscribers map[string]map[*net.Conn]*subscriber
}

func StartServer() error {

	ln, err := net.Listen("tcp", ":6379")

	if err != nil {
		return err
	}

	server := server{make(chan infopackage, 1000), NewDB(), sync.Mutex{}, NewAof(), make(map[*net.Conn]map[string]*subscriber), make(map[string]map[*net.Conn]*subscriber)}

	go func() {
		// Listen on localhost:6060 for pprof endpoints
		log.Println(http.ListenAndServe(":6060", nil))
	}()

	server.ReloadAof()

	go server.processRequest()

	go server.WriteToAof()

	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	go func() {
		for range ticker.C {
			server.reWriteDB()
		}
	}()

	fmt.Print("Server hash started\n")

	for {
		conn, err := ln.Accept()

		if err != nil {
			log.Printf("Error in accepting connection, %s", err.Error())
		}

		go server.handleConnection(&conn)
	}
}

func (server *server) processRequest() {

	for {
		clientinfo := <-server.clientinfo

		//process the request

		str, write_cmd := server.ProcessCommand(clientinfo.command, clientinfo.connection)

		clientinfo.command.ReplyCh <- str

		if write_cmd {

			server.aofhandler.aofbuffer <- clientinfo.command
		}
	}
}

func (server *server) handleConnection(connection *net.Conn) {

	reader := resp.NewReader(bufio.NewReader(*connection))
	writer := bufio.NewWriter(*connection)

	for {
		command, err := reader.ConstructCommand()

		if err == io.EOF {
			break
		}

		command.ReplyCh = make(chan string)

		server.clientinfo <- infopackage{connection, &command}

		response := <-command.ReplyCh

		writer.Write([]byte(response))
		writer.Flush()
	}
}

func (sub *subscriber) handlerPublishRequest() {

	writer := bufio.NewWriter(*sub.connection)

	for {

		select {
		case response := <-sub.respChan:
			writer.Write([]byte(response))
			writer.Flush()

		case <-sub.done:
			return
		}

	}
}
