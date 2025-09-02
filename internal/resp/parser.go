package resp

import (
	"bufio"
)

type RespReader struct {
	respReader *bufio.Reader
}

func (reader *RespReader) getNextByte() (byte, error) {
	data, err := reader.respReader.ReadByte()

	if err != nil {
		return data, err
	}

	//fmt.Printf("Byte is : %s\n", string(data))

	return data, nil
}

func (reader *RespReader) getLine() []byte {

	reader.getNextByte() //skip $

	reader.GetLen()

	line, _ := reader.respReader.ReadBytes(byte('\n'))

	return line[:len(line)-2]
}

func NewReader(reader *bufio.Reader) *RespReader {
	respReader := RespReader{reader}

	return &respReader
}

func (reader *RespReader) skipWhiteSpaces() {

	for {

		data, _ := reader.getNextByte()

		if data == '\n' {
			break
		}
	}
}

func (reader *RespReader) GetLen() int {

	val := 0

	for {

		data, _ := reader.getNextByte()

		if data < '0' || data > '9' {
			break
		}

		val = 10*val + int(data-'0')
	}

	reader.skipWhiteSpaces()

	return val
}

func (reader *RespReader) ConstructCommand() (Command, error) {
	command := Command{}

	_, err := reader.getNextByte()

	if err != nil {
		return command, err
	}

	len := reader.GetLen()

	command.Name = string(reader.getLine())

	for i := 0; i < len-1; i++ {
		command.Args = append(command.Args, string(reader.getLine()))
	}

	return command, nil
}
