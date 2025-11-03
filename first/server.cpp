#include <iostream> 
#include <cstring> 
#include <thread> 
#include <vector> 
#include <unistd.h> 
#include <sys/socket.h> 
#include <netinet/in.h> 
#include <mutex>
#include <algorithm>
 
#define PORT 8080
#define BUFFER_SIZE 1024

std::mutex topic_mutex;
 
void handle_client(int client_fd, std::vector<std::string>& topics, std::vector<std::vector<int>*>& queue) { 
    char buffer[BUFFER_SIZE];
    memset(buffer, 0, BUFFER_SIZE); 
    std::string message(buffer);
    bool isSubscriber = false, isPublisher = false;
    bool doSetup = true;
    int topic_index = 0;

    while (true) { 
        memset(buffer, 0, BUFFER_SIZE); 
        int bytes_received = read(client_fd, buffer, BUFFER_SIZE - 1); 
 
        if (bytes_received <= 0) { 
            std::cout << "Client disconnected.\n"; 
            break; 
        }

        message = std::string(buffer);
        std::cout << (message.find(' ') != std::string::npos) << std::endl;
        if (message.find(' ') != std::string::npos)
        {
            char delimiter = ' ';
            std::vector<std::string> parts;

            size_t start = 0;
            size_t end = message.find(delimiter);
            while (end != std::string::npos) {
                parts.push_back(message.substr(start, end - start));
                start = end + 1;
                end = message.find(delimiter, start);
            }
            parts.push_back(message.substr(start));

            if (parts[0] == "UNSUBSCRIBE" && parts.size() >= 2)
            {
                std::string unsub_topic = parts[1];
                std::lock_guard<std::mutex> lock(topic_mutex);

                for (size_t i = 0; i < topics.size(); ++i)
                {
                    if (topics[i] == unsub_topic)
                    {
                        auto& subscribers = *queue[i];
                        auto it = std::find(subscribers.begin(), subscribers.end(), client_fd);
                        if (it != subscribers.end())
                        {
                            subscribers.erase(it);
                            std::cout << "Client " << client_fd << " unsubscribed from topic: " << unsub_topic << std::endl;
                            isSubscriber = false;
                        }
                        break;
                    }
                }
            }
            else if (parts[0] == "SUBSCRIBER" && parts.size() >= 2)
            {
                doSetup = true;
                isSubscriber = true;
                message = parts[1];
            }
            else if (parts[0] == "PUBLISHER" && parts.size() >= 2 && !isPublisher)
            {
                doSetup = true;
                isPublisher = true;
                message = parts[1];
            }
            else if (message == "LIST TOPICS")
            {
                std::lock_guard<std::mutex> lock(topic_mutex);

                std::string response;
                if (topics.empty()) {
                    response = "No topics available.\n";
                } else {
                    response = "Available topics:\n";
                    for (const auto& topic : topics) {
                        response += "- " + topic + "\n";
                    }
                }

                send(client_fd, response.c_str(), response.size(), 0);
                continue;
            }

            if (doSetup)
            {
                {
                    std::lock_guard<std::mutex> lock(topic_mutex);
                    bool topicExists = false;
                    int index = 0;
                    for (std::string topic : topics)
                    {
                        if (message == topic)
                        {
                            topicExists = true;
                            topic_index = index;
                            queue[index]->push_back(client_fd);
                            std::cout << "Added a client to an existing topic: " << message << std::endl;
                            break;
                        }
                        index++;
                        }
                    if (!topicExists)
                    {
                        topics.push_back(message);
                        std::vector<int>* clients = new std::vector<int>();
                        clients->push_back(client_fd);
                        queue.push_back(clients);
                        topic_index = index;
                        std::cout << "Created a topic: " << message << std::endl;
                    }
                }
                doSetup = false;
            }
        
        }
            

        if (!isPublisher)
            continue;
        {
            std::lock_guard<std::mutex> lock(topic_mutex);
            std::cout << "Received from client: " << buffer << " --> " << std::endl; 
            //send(client_fd, buffer, bytes_received, 0); 
            for (auto subscriber : *queue[topic_index])
            {
                send(subscriber, buffer, bytes_received, 0);
                std::cout << "Sent to client " << subscriber << " the following: " << buffer << "\n"; 
            }
        }
        
    } 
 
    close(client_fd); 
} 
 
int main() { 
    int server_fd = socket(AF_INET, SOCK_STREAM, 0); 
    sockaddr_in address = {AF_INET, htons(PORT), INADDR_ANY}; 
    int option_value = 1; 
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &option_value, sizeof(int)); 
    bind(server_fd, (sockaddr*)&address, sizeof(address)); 
    listen(server_fd, 3); 
 
    std::cout << "Server is running on port " << PORT << " and waiting for connections...\n"; 
 
    std::vector<std::thread> client_threads;
    std::vector<std::string> topics;
    std::vector<std::vector<int>*> queue;
 
    while (true) { 
        int client_fd = accept(server_fd, nullptr, nullptr); 
        if (client_fd >= 0) { 
            std::cout << "Client connected.\n"; 
            // Start a new thread to handle the client 
            client_threads.emplace_back(handle_client, client_fd, std::ref(topics), std::ref(queue)); 
        } 
    } 
 
    // Wait for all client threads to finish (never reached in this infinite loop) 
    for (auto& t : client_threads) { 
        t.join(); 
    } 
 
    close(server_fd);
    for (auto v : queue)
    {
        delete v;
    }
    return 0; 
} 