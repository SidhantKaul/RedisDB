package server

type ValueType int

const (
	StringType ValueType = 0
	HashType   ValueType = 1
	ListType   ValueType = 2
)

const (
	redisDBFile       = "RedisDB.txt"
	redisTempDBFile   = "RedisDB.temp.txt"
	redisDeltaFile    = "RedisDB.del.txt"
	redisDeltaRotFile = "RedisDB.rot.del.txt"
)
