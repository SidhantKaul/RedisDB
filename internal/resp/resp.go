package resp

type Command struct {
	Name    string   // Command name (e.g., "SET", "GET", "PING")
	Args    []string // Arguments (e.g., ["mykey", "myvalue"])
	ReplyCh chan string
}

const CRLF = "\r\n"
