package server

import (
	"RedisDB/internal/resp"
	"bufio"
	"io"
	"log"
	"os"
	"sync"
	"time"
)

type AOFHandler struct {
	deltaDataList   []byte
	filehandle      *os.File
	aoffilewriter   *bufio.Writer
	deltawriter     *bufio.Writer
	aofbuffer       chan *resp.Command
	fileRewritelock sync.Mutex
	aoffilelock     sync.Mutex
	fileRewrite     bool
}

func NewAof() *AOFHandler {
	file, err := os.OpenFile(redisDBFile, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		log.Printf("Error is opening/creating file, %s", err.Error())
	}

	filehandler := AOFHandler{make([]byte, 0), file, bufio.NewWriter(file), nil, make(chan *resp.Command, 1000), sync.Mutex{}, sync.Mutex{}, false}

	return &filehandler
}

func (server *server) ReloadAof() {

	reader := resp.NewReader(bufio.NewReader(server.aofhandler.filehandle))

	for {
		cmd, endoffile := reader.ConstructCommand()

		if endoffile == io.EOF {
			break
		}

		server.ProcessCommand(&cmd, nil)
	}

}

func (server *server) WriteToAof() {
	ticker := time.NewTicker(1 * time.Second)
	cmdList := make([]*resp.Command, 0)

	for {
		select {

		case cmd := <-server.aofhandler.aofbuffer:
			cmdList = append(cmdList, cmd)
		case <-ticker.C:

			for _, cmd := range cmdList {
				//write to AOF

				buff := resp.SerializeCommand(cmd)

				if len(buff) == 0 {
					continue
				}

				server.writeDeltaFile(buff)

				server.writeToAofFile(buff)

			}

			cmdList = make([]*resp.Command, 0)
		}
	}
}

func (server *server) writeToAofFile(buff []byte) {
	server.aofhandler.aoffilelock.Lock()

	defer server.aofhandler.aoffilelock.Unlock()

	_, err := server.aofhandler.aoffilewriter.Write(buff)

	if err != nil {
		log.Printf("Issue with writing to the file")
	}

	server.aofhandler.aoffilewriter.Flush()

}

func (server *server) writeDeltaFile(buff []byte) {

	server.aofhandler.aoffilelock.Lock()
	server.aofhandler.fileRewritelock.Lock()

	defer func() {
		server.aofhandler.fileRewritelock.Unlock()
		server.aofhandler.aoffilelock.Unlock()
	}()

	if !server.aofhandler.fileRewrite {
		return
	}

	server.aofhandler.deltaDataList = append(server.aofhandler.deltaDataList, buff...)
}

func (server *server) reWriteDB() {

	arr_to_use := make([]byte, 0)

	server.aofhandler.fileRewritelock.Lock()

	server.aofhandler.fileRewrite = true

	server.aofhandler.fileRewritelock.Unlock()

	db := server.CreateDBCopy()

	tempaoffile := server.WriteDBToFile(db)

	defer server.deleteIntermediateFiles()

	tempfileWriter := bufio.NewWriter(tempaoffile)

	server.aofhandler.aoffilelock.Lock()

	tempfileWriter.Write(server.aofhandler.deltaDataList)
	tempfileWriter.Flush()

	os.Rename(redisTempDBFile, redisDBFile)

	tempaoffilehandler := server.aofhandler.filehandle

	server.aofhandler.filehandle = tempaoffile

	server.aofhandler.aoffilewriter = bufio.NewWriter(tempaoffile)

	server.aofhandler.filehandle.Sync()

	dir, err := os.Open(".") // parent directory of the file
	if err != nil {
		log.Printf("Error in opening the folder to sync, %s", err.Error())

		server.aofhandler.aoffilelock.Unlock()
		return
	}

	if err := dir.Sync(); err != nil {
		log.Printf("Error in opening the folder to sync, %s", err.Error())

		server.aofhandler.aoffilelock.Unlock()

		return
	}

	server.aofhandler.fileRewritelock.Lock()

	server.aofhandler.fileRewrite = false

	server.aofhandler.fileRewritelock.Unlock()

	server.aofhandler.deltaDataList = arr_to_use

	server.aofhandler.aoffilelock.Unlock()

	tempaoffilehandler.Close()
}

func (server *server) deleteIntermediateFiles() {

	if err := os.Remove(redisTempDBFile); (!os.IsNotExist(err)) && err != nil {
		log.Printf("Error deleting %s: %v\n", redisTempDBFile, err)
	}

}

func (server *server) WriteDBToFile(db *DB) *os.File {

	tempfilehandle, err := os.OpenFile(redisTempDBFile, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)

	if err != nil {
		log.Printf("Some error in creating a temp file for DB merging")

		return nil
	}

	writer := bufio.NewWriter(tempfilehandle)

	for key, val := range db.data {
		var buff []byte

		switch val.Type {
		case StringType:
			if str, ok := val.Data.(string); ok {
				buff = resp.SerializeSetDB(key, str)
			}
		case ListType:
			if list, ok := val.Data.([]string); ok {
				buff = resp.SerializeListDB(key, list)
			}
		default:
			if hm, ok := val.Data.(map[string]string); ok {
				buff = resp.SerializeHashDB(key, hm)
			}
		}

		//write this buf to file now
		writer.Write(buff)
	}

	writer.Flush()

	tempfilehandle.Sync()

	return tempfilehandle
}
