package server

import (
	"RedisDB/internal/resp"
	"net"
	"strconv"
)

type Value struct {
	Type ValueType
	Data interface{}
}

type DB struct {
	data map[string]Value
}

func NewDB() *DB {

	db := DB{make(map[string]Value)}

	return &db
}

func (server *server) set(cmd *resp.Command) string {

	if len(cmd.Args) != 2 {
		return resp.ConstructErrorMsg("SET command not called with correct number of arguments")
	}

	server.dblock.Lock()

	defer server.dblock.Unlock()

	val := Value{StringType, cmd.Args[1]}
	key := cmd.Args[0]

	str_val, exsists := server.db.data[key]

	if exsists && str_val.Type != StringType {
		cmd.ReplyCh <- resp.ConstructErrorMsg("SET commands key already exsits as a different data type")
		return resp.ConstructErrorMsg("SET commands key already exsits as a different data type")
	}

	server.db.data[key] = val

	return resp.ConstructSetReply()
}

func (server *server) hset(cmd *resp.Command) string {

	if len(cmd.Args) != 3 {
		return resp.ConstructErrorMsg("HSET command not called with correct number of arguments")
	}

	hash := cmd.Args[0]
	field := cmd.Args[1]
	val := cmd.Args[2]
	keyExisits := false

	server.dblock.Lock()

	defer server.dblock.Unlock()

	strVal, exsists := server.db.data[hash]

	keyExisits = exsists
	if exsists {

		if strVal.Type != HashType {
			return resp.ConstructErrorMsg("HSET commands key already exsits as a different data type")
		}

		_, exsists := strVal.Data.(map[string]string)[field]

		strVal.Data.(map[string]string)[field] = val

		server.db.data[hash] = strVal

		keyExisits = exsists

	} else {

		server.db.data[hash] = Value{HashType, make(map[string]string)}

		server.db.data[hash].Data.(map[string]string)[field] = val
	}

	return resp.ConstructHSetReply(keyExisits)
}

func (server *server) lpush(cmd *resp.Command) string {

	if len(cmd.Args) < 2 {
		return resp.ConstructErrorMsg("LPUSHs command not called with correct number of arguments")
	}

	key := cmd.Args[0]

	server.dblock.Lock()

	defer server.dblock.Unlock()

	_, exsists := server.db.data[key]

	if !exsists {
		server.db.data[key] = Value{ListType, make([]string, 0)}

	} else {

		if server.db.data[key].Type != ListType {
			return resp.ConstructErrorMsg("LPUSH command not called with correct datatype")
		}
	}

	val_arr := server.db.data[key].Data.([]string)

	val_arr = append(cmd.Args[1:], val_arr...)

	server.db.data[key] = Value{ListType, val_arr}

	return resp.ConstructLPushReply(len(val_arr))
}

func (server *server) get(cmd *resp.Command) string {
	if len(cmd.Args) != 1 {
		return resp.ConstructErrorMsg("GET command requires exactly one argument")
	}

	server.dblock.Lock()

	defer server.dblock.Unlock()

	key := cmd.Args[0]

	valContainer, exists := server.db.data[key]

	if !exists {
		return resp.ConstructGetReply(false, "")
	}

	if valContainer.Type != StringType {
		return resp.ConstructErrorMsg("WRONGTYPE Operation against a key holding the wrong kind of value")

	}

	val := valContainer.Data.(string)

	return resp.ConstructGetReply(true, val)
}

func (server *server) hget(cmd *resp.Command) string {

	if len(cmd.Args) != 2 {

		return resp.ConstructErrorMsg("HGET command not called with correct number of arguments")

	}

	key := cmd.Args[0]
	hash := cmd.Args[1]

	server.dblock.Lock()

	defer server.dblock.Unlock()

	valContainer, exsists := server.db.data[key]

	if !exsists {
		return resp.ConstructGetReply(false, "")

	} else if valContainer.Type != HashType {
		return resp.ConstructErrorMsg("WRONGTYPE Operation against a key holding the wrong kind of value")

	}

	val, exists := valContainer.Data.(map[string]string)[hash]

	if !exists {
		return resp.ConstructGetReply(false, "")
	}

	//use this value

	return resp.ConstructGetReply(true, val)
}

func (server *server) lpop(cmd *resp.Command) string {
	if len(cmd.Args) != 1 {
		return resp.ConstructErrorMsg("LPOP command not called with correct number of arguments")

	}

	server.dblock.Lock()

	defer server.dblock.Unlock()

	key := cmd.Args[0]
	valContainer, exists := server.db.data[key]

	if !exists {
		return resp.ConstructGetReply(false, "")
	}

	if valContainer.Type != ListType {
		return resp.ConstructErrorMsg("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	list := valContainer.Data.([]string)
	if len(list) == 0 {
		return resp.ConstructGetReply(false, "")
	}

	retVal := list[0]
	list = list[1:] // Remove first element

	if len(list) == 0 {
		delete(server.db.data, key)
	} else {
		valContainer.Data = list
		server.db.data[key] = valContainer // Update DB
	}

	return resp.ConstructGetReply(true, retVal)
}

func (server *server) lrange(cmd *resp.Command) string {
	if len(cmd.Args) != 3 {
		return resp.ConstructErrorMsg("LRANGE command not called with correct number of arguments")
	}

	key := cmd.Args[0]
	startIdx, err1 := strconv.Atoi(cmd.Args[1])
	endIdx, err2 := strconv.Atoi(cmd.Args[2])

	if err1 != nil || err2 != nil {
		return resp.ConstructErrorMsg("LRANGE command has invalid integer arguments")
	}

	server.dblock.Lock()

	defer server.dblock.Unlock()

	valContainer, exists := server.db.data[key]

	if !exists {
		return resp.ConstructArrayGetReply([]string{}) // Empty array if key doesn't exist
	}

	if valContainer.Type != ListType {
		return resp.ConstructErrorMsg("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	list := valContainer.Data.([]string)
	length := len(list)

	// Handle negative indexes like Redis
	if startIdx < 0 {
		startIdx = length + startIdx
	}
	if endIdx < 0 {
		endIdx = length + endIdx
	}

	if startIdx >= length {
		return resp.ConstructArrayGetReply([]string{}) // Empty array if range invalid
	}

	if endIdx >= length {
		endIdx = length - 1
	}

	if startIdx > endIdx || startIdx >= length {
		return resp.ConstructArrayGetReply([]string{}) // Empty array if range invalid
	}

	// Redis LRANGE is inclusive, Go slices are exclusive → add +1
	val := list[startIdx : endIdx+1]

	return resp.ConstructArrayGetReply(val)
}

func (server *server) ping(cmd *resp.Command) string {
	if len(cmd.Args) > 1 {
		return resp.ConstructErrorMsg("PING is not passed with the correct number of arguments")
	}

	var str string

	if len(cmd.Args) == 0 {
		str = "+PONG" + resp.CRLF

	} else {
		str = "$" + strconv.Itoa(len(cmd.Args[0])) + resp.CRLF + cmd.Args[0] + resp.CRLF
	}

	return str
}

func (server *server) processPub(cmd *resp.Command) string {

	if len(cmd.Args) != 2 {
		return resp.ConstructErrorMsg("PUB is not passed with the correct number of arguments")
	}

	key := cmd.Args[0]

	sublist := server.channelSubscribers[key]

	for _, sub := range sublist {
		sub.respChan <- resp.CreateCommadForSub(cmd)
	}

	return ":1\r\n"
}

func (server *server) processSub(cmd *resp.Command, connection *net.Conn) string {

	if len(cmd.Args) != 1 {
		return resp.ConstructErrorMsg("SUB is not passed with the correct number of arguments")
	}

	channel := cmd.Args[0]

	_, exsists := server.subscribers[connection]

	if !exsists {
		server.subscribers[connection] = make(map[string]*subscriber)
	}

	// now the map contains the channel

	var sub *subscriber

	exsisintSub, subExsists := server.subscribers[connection][channel]

	count := len(server.subscribers[connection])

	if subExsists {
		sub = exsisintSub

	} else {
		sub = &subscriber{make(chan string), connection, make(chan struct{})}

		server.subscribers[connection][channel] = sub

		count += 1

		go sub.handlerPublishRequest()
	}

	_, initialized := server.channelSubscribers[channel][connection]

	if !initialized {
		server.channelSubscribers[channel] = make(map[*net.Conn]*subscriber)
	}

	server.channelSubscribers[channel][connection] = sub

	return resp.CreateSubUnSubAck(channel, "subscribe", count)

}

func (server *server) processUnSub(cmd *resp.Command, connection *net.Conn) string {

	if len(cmd.Args) != 1 {
		return resp.ConstructErrorMsg("SUB is not passed with the correct number of arguments")
	}

	channel := cmd.Args[0]

	_, hasSubscribed := server.subscribers[connection]

	if !hasSubscribed {
		return resp.CreateSubUnSubAck(channel, "unsubscribe", 0)
	}

	_, subscribedToThisChannel := server.subscribers[connection][channel]

	count := len(server.subscribers[connection])

	if !subscribedToThisChannel {
		return resp.CreateSubUnSubAck(channel, "unsubscribe", count)
	}

	sub := server.subscribers[connection][channel]

	delete(server.subscribers[connection], channel)

	isEmpty := (len(server.subscribers[connection]) == 0)

	if isEmpty {
		delete(server.subscribers, connection)
	}

	delete(server.channelSubscribers[channel], connection)

	isEmpty = (len(server.channelSubscribers[channel]) == 0)

	if isEmpty {
		delete(server.channelSubscribers, channel)
	}

	defer func() { sub.done <- struct{}{} }()

	return resp.CreateSubUnSubAck(channel, "unsubscribe", count-1)
}

func (server *server) ProcessCommand(cmd *resp.Command, connection *net.Conn) (string, bool) { // return true if a write command

	ret_val := false
	var str string

	switch cmd.Name {
	case "PING":
		str = server.ping(cmd)
	case "SET":
		str = server.set(cmd)
		ret_val = true
	case "GET":
		str = server.get(cmd)
	case "HSET":
		str = server.hset(cmd)
		ret_val = true
	case "HGET":
		str = server.hget(cmd)
	case "LPUSH":
		str = server.lpush(cmd)
		ret_val = true
	case "LPOP":
		str = server.lpop(cmd)
		ret_val = true
	case "LRANGE":
		str = server.lrange(cmd)
	case "SUB":
		str = server.processSub(cmd, connection)
	case "UNSUB":
		str = server.processUnSub(cmd, connection)
	case "PUB":
		str = server.processPub(cmd)

	default:
		str = resp.ConstructErrorMsg("unknown command")
	}

	return str, ret_val

}

func (server *server) CreateDBCopy() *DB {

	server.dblock.Lock()
	defer server.dblock.Unlock()

	newData := make(map[string]Value, len(server.db.data))

	for k, v := range server.db.data {
		var copied Value

		switch v.Type {
		case StringType:
			// Strings are immutable in Go → safe to reuse
			copied = Value{Type: v.Type, Data: v.Data.(string)}

		case ListType:
			// Copy slice
			orig := v.Data.([]string)
			sliceCopy := append([]string(nil), orig...)
			copied = Value{Type: v.Type, Data: sliceCopy}

		case HashType:
			// Copy map
			orig := v.Data.(map[string]string)
			mapCopy := make(map[string]string, len(orig))
			for hk, hv := range orig {
				mapCopy[hk] = hv
			}
			copied = Value{Type: v.Type, Data: mapCopy}

		default:
			// Fallback: shallow copy Data
			copied = v
		}

		newData[k] = copied
	}

	return &DB{newData}
}
