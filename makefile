hello:
	echo "hello world"

Val: threadPool.c
	gcc threadPool.c -o pool
	valgrind --leak-check=full --verbose ./pool

ThreadPool: threadPool.c
	gcc threadPool.c -o pool
