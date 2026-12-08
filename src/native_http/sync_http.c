#include <arpa/inet.h>
#include <errno.h>
#include <moonbit.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static int send_all(int fd, const uint8_t *buf, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    ssize_t n = send(fd, buf + sent, len - sent, 0);
    if (n <= 0) {
      if (n < 0 && errno == EINTR) continue;
      return -1;
    }
    sent += (size_t)n;
  }
  return 0;
}

static uint8_t *find_crlfcrlf(uint8_t *buf, size_t len) {
  if (len < 4) return NULL;
  for (size_t i = 0; i + 3 < len; i++) {
    if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' &&
        buf[i + 3] == '\n') {
      return buf + i;
    }
  }
  return NULL;
}

moonbit_bytes_t quack_http_post_sync(
    moonbit_bytes_t host_bytes,
    int32_t host_len,
    int32_t port,
    moonbit_bytes_t body_bytes,
    int32_t body_len,
    int32_t max_bytes,
    int32_t *out_status) {
  out_status[0] = -1;
  if (host_len <= 0 || host_len >= 128 || port <= 0 || port > 65535 ||
      body_len < 0 || max_bytes <= 0) {
    return moonbit_make_bytes_raw(0);
  }
  char host[128];
  memcpy(host, host_bytes, (size_t)host_len);
  host[host_len] = '\0';

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);
  if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
    out_status[0] = -2;
    return moonbit_make_bytes_raw(0);
  }

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    out_status[0] = -3;
    return moonbit_make_bytes_raw(0);
  }

  struct timeval tv;
  tv.tv_sec = 8;
  tv.tv_usec = 0;
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

  if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    close(fd);
    out_status[0] = -4;
    return moonbit_make_bytes_raw(0);
  }

  char header[512];
  int hlen = snprintf(
      header,
      sizeof(header),
      "POST /quack HTTP/1.1\r\n"
      "Host: %s:%d\r\n"
      "Content-Type: application/vnd.duckdb\r\n"
      "Accept: application/vnd.duckdb\r\n"
      "Content-Length: %d\r\n"
      "Connection: close\r\n\r\n",
      host,
      port,
      body_len);
  if (hlen <= 0 || hlen >= (int)sizeof(header) ||
      send_all(fd, (const uint8_t *)header, (size_t)hlen) != 0 ||
      (body_len > 0 && send_all(fd, body_bytes, (size_t)body_len) != 0)) {
    close(fd);
    out_status[0] = -5;
    return moonbit_make_bytes_raw(0);
  }

  size_t cap = 16384;
  size_t total = 0;
  size_t limit = (size_t)max_bytes + 16384;
  uint8_t *buf = (uint8_t *)malloc(cap);
  if (!buf) {
    close(fd);
    out_status[0] = -6;
    return moonbit_make_bytes_raw(0);
  }

  while (1) {
    if (total == cap) {
      size_t next_cap = cap * 2;
      if (next_cap > limit) next_cap = limit;
      if (next_cap == cap) {
        free(buf);
        close(fd);
        out_status[0] = -7;
        return moonbit_make_bytes_raw(0);
      }
      uint8_t *nb = (uint8_t *)realloc(buf, next_cap);
      if (!nb) {
        free(buf);
        close(fd);
        out_status[0] = -6;
        return moonbit_make_bytes_raw(0);
      }
      buf = nb;
      cap = next_cap;
    }
    ssize_t n = recv(fd, buf + total, cap - total, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      free(buf);
      close(fd);
      out_status[0] = -8;
      return moonbit_make_bytes_raw(0);
    }
    if (n == 0) break;
    total += (size_t)n;
  }
  close(fd);

  uint8_t *sep = find_crlfcrlf(buf, total);
  if (!sep) {
    free(buf);
    out_status[0] = -9;
    return moonbit_make_bytes_raw(0);
  }
  size_t head_len = (size_t)(sep - buf);
  size_t body_offset = head_len + 4;
  size_t resp_body_len = total - body_offset;

  int status_code = 0;
  if (head_len < 12 || sscanf((const char *)buf, "HTTP/%*d.%*d %d", &status_code) != 1) {
    free(buf);
    out_status[0] = -10;
    return moonbit_make_bytes_raw(0);
  }
  out_status[0] = (int32_t)status_code;
  if (resp_body_len > (size_t)max_bytes) {
    free(buf);
    out_status[0] = -7;
    return moonbit_make_bytes_raw(0);
  }

  moonbit_bytes_t out = moonbit_make_bytes_raw((int32_t)resp_body_len);
  if (resp_body_len > 0) {
    memcpy(out, buf + body_offset, resp_body_len);
  }
  free(buf);
  return out;
}
