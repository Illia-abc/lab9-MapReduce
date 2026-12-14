CXX      = g++
CXXFLAGS = -std=c++20 -O2 -Wall -Wextra -pthread
 
all: lab9_task1 lab9_task2
 
lab9_task1: task1_main.cpp safe_queue.hpp thread_pool.hpp
	$(CXX) $(CXXFLAGS) task1_main.cpp -o lab9_task1
 
lab9_task2: task2_main.cpp safe_queue.hpp thread_pool.hpp
	$(CXX) $(CXXFLAGS) task2_main.cpp -o lab9_task2
 
tsan: task1_main.cpp
	$(CXX) -std=c++20 -O1 -g -fsanitize=thread -pthread task1_main.cpp -o lab9_task1_tsan
 
clean:
	rm -f lab9_task1 lab9_task2 lab9_task1_tsan server_logs.txt
