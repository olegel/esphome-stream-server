#include "stream_server.h"

#include "esphome/core/helpers.h"
#include "esphome/core/log.h"
#include "esphome/core/util.h"
#include "esphome/core/version.h"

#include "esphome/components/socket/socket.h"

#include <algorithm>
#include <new>

static const char *TAG = "stream_server";

using namespace esphome;

void StreamServerComponent::setup() {
    ESP_LOGCONFIG(TAG, "Setting up stream server...");

    this->buf_.reset(new (std::nothrow) uint8_t[this->buf_size_]);
    if (!this->buf_) {
        ESP_LOGE(TAG, "Cannot allocate stream buffer");
        this->mark_failed();
        return;
    }

    struct sockaddr_storage bind_addr;
#if ESPHOME_VERSION_CODE >= VERSION_CODE(2023, 4, 0)
    socklen_t bind_addrlen = socket::set_sockaddr_any(reinterpret_cast<struct sockaddr *>(&bind_addr), sizeof(bind_addr), this->port_);
#else
    socklen_t bind_addrlen = socket::set_sockaddr_any(reinterpret_cast<struct sockaddr *>(&bind_addr), sizeof(bind_addr), htons(this->port_));
#endif

    if (bind_addrlen == 0) {
        ESP_LOGE(TAG, "Cannot prepare address for port %u", this->port_);
        this->mark_failed();
        return;
    }

#if ESPHOME_VERSION_CODE >= VERSION_CODE(2026, 3, 0)
    auto listener = socket::socket_ip_loop_monitored(SOCK_STREAM, 0);
#else
    auto listener = socket::socket_ip(SOCK_STREAM, 0);
#endif
    if (!listener) {
        ESP_LOGE(TAG, "Cannot create TCP socket: errno %d", errno);
        this->mark_failed();
        return;
    }
    if (listener->setblocking(false) != 0) {
        ESP_LOGE(TAG, "Cannot set nonblocking mode: errno %d", errno);
        this->mark_failed();
        return;
    }
    if (listener->bind(reinterpret_cast<struct sockaddr *>(&bind_addr), bind_addrlen) != 0) {
        ESP_LOGE(TAG, "Cannot bind port %u: errno %d", this->port_, errno);
        this->mark_failed();
        return;
    }
    if (listener->listen(8) != 0) {
        ESP_LOGE(TAG, "Cannot listen on port %u: errno %d", this->port_, errno);
        this->mark_failed();
        return;
    }

    this->socket_ = std::move(listener);
    this->publish_sensor();
}

void StreamServerComponent::loop() {
    if (!this->socket_)
        return;
    this->accept();
    this->read();
    this->flush();
    this->write();
    this->cleanup();
}

void StreamServerComponent::dump_config() {
    ESP_LOGCONFIG(TAG, "Stream Server:\n  TCP port: %u", this->port_);
#ifdef USE_BINARY_SENSOR
    LOG_BINARY_SENSOR("  ", "Connected:", this->connected_sensor_);
#endif
#ifdef USE_SENSOR
    LOG_SENSOR("  ", "Connection count:", this->connection_count_sensor_);
#endif
}

void StreamServerComponent::on_shutdown() {
    this->socket_.reset();

    for (const Client &client : this->clients_)
        client.socket->shutdown(SHUT_RDWR);
}

void StreamServerComponent::publish_sensor() {
#ifdef USE_BINARY_SENSOR
    if (this->connected_sensor_)
        this->connected_sensor_->publish_state(this->clients_.size() > 0);
#endif
#ifdef USE_SENSOR
    if (this->connection_count_sensor_)
        this->connection_count_sensor_->publish_state(this->clients_.size());
#endif
}

void StreamServerComponent::accept() {
    struct sockaddr_storage client_addr;
    socklen_t client_addrlen = sizeof(client_addr);
    std::unique_ptr<socket::Socket> socket = this->socket_->accept(reinterpret_cast<struct sockaddr *>(&client_addr), &client_addrlen);
    if (!socket)
        return;

    if (socket->setblocking(false) != 0) {
        ESP_LOGW(TAG, "Cannot set client nonblocking mode: errno %d", errno);
        return;
    }

#if ESPHOME_VERSION_CODE >= VERSION_CODE(2026, 1, 0)
    char peer[socket::SOCKADDR_STR_LEN];
    const size_t length = socket->getpeername_to(peer);
    std::string identifier(peer, length);
#else
    std::string identifier = socket->getpeername();
#endif

    ESP_LOGD(TAG, "New client connected from %s", identifier.c_str());
    this->clients_.emplace_back(std::move(socket), std::move(identifier), this->buf_head_);
    this->publish_sensor();
}

void StreamServerComponent::cleanup() {
    auto discriminator = [](const Client &client) { return !client.disconnected; };
    auto last_client = std::partition(this->clients_.begin(), this->clients_.end(), discriminator);
    if (last_client != this->clients_.end()) {
        this->clients_.erase(last_client, this->clients_.end());
        this->publish_sensor();
    }
}

void StreamServerComponent::read() {
    size_t len = 0;
    int available;
    while ((available = this->stream_->available()) > 0) {
        size_t free = this->buf_size_ - (this->buf_head_ - this->buf_tail_);
        if (free == 0) {
            // Only overwrite if nothing has been added yet, otherwise give flush() a chance to empty the buffer first.
            if (len > 0)
                return;

            ESP_LOGE(TAG, "Incoming bytes available, but outgoing buffer is full: stream will be corrupted!");
            free = std::min<size_t>(available, this->buf_size_);
            this->buf_tail_ += free;
            for (Client &client : this->clients_) {
                // Compare distances so wrapping size_t counters remain valid.
                if (this->buf_head_ - client.position > this->buf_head_ - this->buf_tail_) {
                    ESP_LOGW(TAG, "Dropped %u pending bytes for client %s", this->buf_tail_ - client.position, client.identifier.c_str());
                    client.position = this->buf_tail_;
                }
            }
        }

        // Fill all available contiguous space in the ring buffer.
        len = std::min<size_t>(available, std::min<size_t>(this->buf_ahead(this->buf_head_), free));
        if (!this->stream_->read_array(&this->buf_[this->buf_index(this->buf_head_)], len)) {
            ESP_LOGW(TAG, "UART read failed");
            return;
        }
        this->buf_head_ += len;
    }
}

void StreamServerComponent::flush() {
    ssize_t written;
    this->buf_tail_ = this->buf_head_;
    for (Client &client : this->clients_) {
        if (client.disconnected || client.position == this->buf_head_)
            continue;

        // Split the write into two parts: from the current position to the end of the ring buffer, and from the start
        // of the ring buffer until the head. The second part might be zero if no wraparound is necessary.
        struct iovec iov[2];
        iov[0].iov_base = &this->buf_[this->buf_index(client.position)];
        iov[0].iov_len = std::min(this->buf_head_ - client.position, this->buf_ahead(client.position));
        iov[1].iov_base = &this->buf_[0];
        iov[1].iov_len = this->buf_head_ - (client.position + iov[0].iov_len);
        if ((written = client.socket->writev(iov, 2)) > 0) {
            client.position += written;
        } else if (written == 0 || errno == ECONNRESET) {
            ESP_LOGD(TAG, "Client %s disconnected", client.identifier.c_str());
            client.disconnected = true;
            continue;  // don't consider this client when calculating the tail position
        } else if (errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR) {
            // Retry on the next loop.
        } else {
            ESP_LOGE(TAG, "Failed to write to client %s with error %d!", client.identifier.c_str(), errno);
            client.disconnected = true;
            continue;
        }

        if (this->buf_head_ - client.position > this->buf_head_ - this->buf_tail_)
            this->buf_tail_ = client.position;
    }
}

void StreamServerComponent::write() {
    uint8_t buf[128];
    ssize_t read;
    for (Client &client : this->clients_) {
        if (client.disconnected)
            continue;

        while ((read = client.socket->read(&buf, sizeof(buf))) > 0)
            this->stream_->write_array(buf, read);

        if (read == 0 || errno == ECONNRESET) {
            ESP_LOGD(TAG, "Client %s disconnected", client.identifier.c_str());
            client.disconnected = true;
        } else if (errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR) {
            // Retry on the next loop.
        } else {
            ESP_LOGW(TAG, "Failed to read from client %s with error %d!", client.identifier.c_str(), errno);
            client.disconnected = true;
        }
    }
}

StreamServerComponent::Client::Client(std::unique_ptr<esphome::socket::Socket> socket, std::string identifier, size_t position)
    : socket(std::move(socket)), identifier{std::move(identifier)}, position{position} {}
