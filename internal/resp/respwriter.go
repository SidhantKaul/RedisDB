package resp

import (
	"fmt"
	"strconv"
)

func ConstructSetReply() string {

	okMsg := "+OK\r\n"

	return okMsg
}

func ConstructHSetReply(newField bool) string {

	str_val := map[bool]string{false: "1", true: "0"}

	retMsg := ":" + str_val[newField] + CRLF

	return retMsg
}

func ConstructLPushReply(size int) string {
	retMsg := ":" + strconv.Itoa(size) + CRLF

	return retMsg
}

func ConstructGetReply(found bool, reply string) string {
	if !found {

		return "$-1\r\n"
	}

	ret := "$" + strconv.Itoa(len(reply)) + CRLF + reply + CRLF

	return ret
}

func ConstructArrayGetReply(arr []string) string {

	ret := "*" + strconv.Itoa(len(arr)) + CRLF

	for i := 0; i < len(arr); i++ {

		ret += ConstructGetReply(true, arr[i])
	}

	return ret
}

func ConstructErrorMsg(errorMsg string) string {

	msg := "-" + errorMsg + CRLF

	return msg
}

func SerializeCommand(cmd *Command) []byte {
	// number of elements = 1 (command name) + len(args)
	elements := 1 + len(cmd.Args)

	buff := make([]byte, 0)

	// Array header
	buff = append(buff, fmt.Sprintf("*%d"+CRLF, elements)...)

	// command name
	buff = append(buff, SerializeBulk(cmd.Name)...)

	// arguments
	for _, arg := range cmd.Args {
		buff = append(buff, SerializeBulk(arg)...)
	}

	return buff
}

// helper to write a bulk string in RESP: $<len>\r\n<data>\r\n
func SerializeBulk(bulk string) string {
	// use byte length so binary-safe
	len := len([]byte(bulk))

	str := ""

	str += fmt.Sprintf("$%d"+CRLF, len)
	str += bulk
	str += CRLF

	return str
}

func SerializeSetDB(key string, value string) []byte {

	str := "*3" + CRLF + "$3" + CRLF + "SET" + CRLF
	str += "$" + strconv.Itoa(len(key)) + CRLF + key + CRLF
	str += "$" + strconv.Itoa(len(value)) + CRLF + value + CRLF

	return []byte(str)
}

func SerializeListDB(key string, arr []string) []byte {

	str := "*" + strconv.Itoa(len(arr)+1) + CRLF + "$5" + CRLF + "LPUSH" + CRLF
	str += "$" + strconv.Itoa(len(key)) + CRLF + key + CRLF

	for _, value := range arr {
		str += "$" + strconv.Itoa(len(value)) + CRLF + value + CRLF
	}

	return []byte(str)
}

func SerializeHashDB(hash string, hashvalue map[string]string) []byte {

	str := ""
	for key, val := range hashvalue {
		str += "*4" + CRLF + "$4" + CRLF + "HSET" + CRLF
		str += "$" + strconv.Itoa(len(hash)) + CRLF + hash + CRLF
		str += "$" + strconv.Itoa(len(key)) + CRLF + key + CRLF
		str += "$" + strconv.Itoa(len(val)) + CRLF + val + CRLF
	}

	return []byte(str)
}

func CreateSubUnSubAck(channel string, cmd string, count int) string {
	ret := "*3" + CRLF

	ret += "$" + strconv.Itoa(len(cmd)) + CRLF + cmd + CRLF

	ret += "$" + strconv.Itoa(len(channel)) + CRLF + channel + CRLF

	ret += ":" + strconv.Itoa(count) + CRLF

	return ret
}

func CreateCommadForSub(cmd *Command) string {

	ret_string := "*" + strconv.Itoa(len(cmd.Args)+1) + CRLF
	ret_string += "$7" + CRLF + "message" + CRLF

	for _, str := range cmd.Args {
		ret_string += ConstructGetReply(true, str)
	}

	return ret_string
}
