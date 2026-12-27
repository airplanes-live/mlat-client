# -*- mode: python; indent-tabs-mode: nil -*-

# Part of mlat-client - an ADS-B multilateration client.
# Copyright 2015, Oliver Jowett <oliver@mutability.co.uk>
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

"""
Common networking bits, based on asyncio
"""

import os
import sys
import errno
import socket
import asyncio
from mlat.client.util import log, log_exc, monotonic_time

import random
random.seed()

__all__ = ('ReconnectingConnection', 'start_connect', 'wait_connected')


def start_connect(family, type, address):
    sock = socket.socket(family, type)
    try:
        sock.setblocking(False)
        sock.connect(address)
    except BlockingIOError:
        pass
    except OSError as e:
        sock.close()
        raise OSError(e.errno, errno.errorcode.get(e.errno, e.strerror))
    except Exception:
        sock.close()
        raise

    return sock


def _wake(waiter):
    if not waiter.done():
        waiter.set_result(None)


async def wait_connected(loop, sock):
    waiter = loop.create_future()
    fd = sock.fileno()
    loop.add_writer(fd, _wake, waiter)
    try:
        await waiter
    finally:
        loop.remove_writer(fd)

    err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
    if err != 0:
        raise OSError(err, os.strerror(err))


class _Channel(asyncio.Protocol):
    def __init__(self, owner):
        self.owner = owner
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        self.owner._channel_connected(self)

    def data_received(self, data):
        self.owner._channel_data(self, data)

    def eof_received(self):
        self.owner._channel_lost(self, None)

    def resume_writing(self):
        self.owner.loop.call_soon(self.owner._channel_writable, self)

    def connection_lost(self, exc):
        self.owner._channel_lost(self, exc)


class ReconnectingConnection:
    """
    Maintains a TCP connection to a particular host/port, reconnecting on
    connection loss.
    """

    reconnect_interval = 10.0

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.addrlist = []
        self.state = 'disconnected'
        self.reconnect_at = None
        self.last_try = 0

        self.loop = None
        self.channel = None
        self._connect_task = None
        self._connect_sock = None

        self.failures = 0
        self._suppress_errors = 0
        self.suppress_until = 0
        self.motdShown = 0

    async def start(self, loop):
        self.loop = loop

    @property
    def suppress_errors(self):
        mono = monotonic_time()
        if self._suppress_errors and mono > self.suppress_until:
            # reset error suppression
            self.failures = 2
            self._suppress_errors = 0
            self.suppress_until = 0

        return self._suppress_errors

    def set_error_suppression(self):
        self._suppress_errors = 1
        self.suppress_until = monotonic_time() + 900
        log('Connection retries will continue, further messages about this connection will be suppressed for 15 minutes')

    def heartbeat(self, now):
        if self.reconnect_at is None or self.reconnect_at > now:
            return
        if self.state == 'ready':
            return
        self.reconnect_at = None
        self.reconnect()

    def _teardown(self):
        task, self._connect_task = self._connect_task, None
        if task is not None:
            task.cancel()

        sock, self._connect_sock = self._connect_sock, None
        if sock is not None:
            self.loop.remove_writer(sock.fileno())
            sock.close()

        channel, self.channel = self.channel, None
        if channel is not None and channel.transport is not None:
            channel.transport.abort()

    def close(self, manual_close=False):
        mono = monotonic_time()
        if mono - self.last_try < 5 * 60:
            # connections shorter than 5 minutes count as failures
            self.failures += 1
            #log(f"failures {self.failures}")

        if self.failures == 3:
            self.set_error_suppression()

        self._teardown()

        if self.state != 'disconnected':
            if not manual_close and not self.suppress_errors:
                log('Lost connection to {host}:{port}', host=self.host, port=self.port)

            self.state = 'disconnected'
            self.reset_connection()
            self.lost_connection()

        if not manual_close:
            self.schedule_reconnect()

    def disconnect(self, reason):
        if self.state != 'disconnected':
            if not self.suppress_errors:
                log('Disconnecting from {host}:{port}: {reason}', host=self.host, port=self.port, reason=reason)
            self.close(True)

    def send(self, data):
        if self.channel is not None and self.channel.transport is not None:
            self.channel.transport.write(data)

    def unsent_bytes(self):
        if self.channel is not None and self.channel.transport is not None:
            return self.channel.transport.get_write_buffer_size()
        return 0

    def schedule_reconnect(self):
        if self.reconnect_at is None:
            mono = monotonic_time()
            other_addresses = 0

            if len(self.addrlist) > 0:
                # we still have more addresses to try,
                # do that soon
                interval = 0.5
                other_addresses = 1
            else:

                interval = self.last_try + self.reconnect_interval - mono + 2 * random.random()

                if interval < 4:
                    interval = 2 + 2 * random.random()

            if not self.suppress_errors and not other_addresses:
                #log(f'Reconnecting in {interval:.1f} seconds')
                pass

            self.reconnect_at = mono + interval

    def refresh_address_list(self):
        self.address

    def reconnect(self):
        if self.state != 'disconnected':
            self.disconnect('About to reconnect')

        self._teardown()

        mono = monotonic_time()

        self.last_try = mono
        try:
            self.reset_connection()


            if len(self.addrlist) == 0:
                # ran out of addresses to try, resolve it again

                self.addrlist = socket.getaddrinfo(host=self.host,
                                                   port=self.port,
                                                   family=socket.AF_UNSPEC,
                                                   type=socket.SOCK_STREAM,
                                                   proto=0,
                                                   flags=0)

            # try the next available address
            a_family, a_type, a_proto, a_canonname, a_sockaddr = self.addrlist[0]
            del self.addrlist[0]

            sock = start_connect(a_family, a_type, a_sockaddr)
        except socket.error as e:
            if not self.suppress_errors:
                log('Connection to {host}:{port} failed: {ex!s}', host=self.host, port=self.port, ex=e)
            self.close()
            return

        self._connect_sock = sock
        self._connect_task = self.loop.create_task(self._connect(sock))

    async def _connect(self, sock):
        try:
            await wait_connected(self.loop, sock)

            channel = self.channel = _Channel(self)
            self._connect_sock = None
            await self.loop.create_connection(lambda: channel, sock=sock)
            self._connect_task = None
        except asyncio.CancelledError:
            raise
        except Exception:
            self._connect_task = None
            self.handle_error()

    def _channel_connected(self, channel):
        if channel is not self.channel:
            channel.transport.abort()
            return

        channel.transport.set_write_buffer_limits(high=0)

        self.state = 'connected'
        self.addrlist = []  # connect was OK, re-resolve next time
        try:
            self.start_connection()
        except Exception:
            self.handle_error()
        self.events_handled()

    def _channel_data(self, channel, data):
        if channel is not self.channel:
            return

        try:
            self.data_received(data)
        except Exception:
            self.handle_error()
        self.events_handled()

    def _channel_writable(self, channel):
        if channel is not self.channel:
            return

        try:
            self.write_ready()
        except Exception:
            self.handle_error()

    def _channel_lost(self, channel, exc):
        if channel is not self.channel:
            return

        if exc is None or isinstance(exc, ConnectionError):
            self.close()
            self.peer_closed()
        else:
            if not self.suppress_errors:
                log('Connection to {host}:{port} lost: {ex!s}',
                    host=self.host,
                    port=self.port,
                    ex=exc)
            self.close()
        self.events_handled()

    def handle_error(self):
        t, v, tb = sys.exc_info()
        if isinstance(v, IOError):
            if not self.suppress_errors:
                log('Connection to {host}:{port} lost: {ex!s}',
                    host=self.host,
                    port=self.port,
                    ex=v)
        else:
            log_exc('Unexpected exception on connection to {host}:{port}',
                    host=self.host,
                    port=self.port)

        self.close()

    def reset_connection(self):
        pass

    def start_connection(self):
        pass

    def data_received(self, data):
        pass

    def write_ready(self):
        pass

    def peer_closed(self):
        pass

    def events_handled(self):
        pass

    def lost_connection(self):
        pass
