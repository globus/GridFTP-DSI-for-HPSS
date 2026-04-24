## About
GridFTP-DSI-for-HPSS is the HPSS Connector for Globus Connect Server. It lets
HPSS administrators create Globus collections for HPSS installations.

## Installation
If you are an admin planning to install the HPSS connector for production use,
go to the
[official docs](https://docs.globus.org/premium-storage-connectors/v5.4/hpss/)
for the most recent installation instructions.

When possible, RPMs for supported platforms are attached to each release on
the [release page](https://github.com/globus/GridFTP-DSI-for-HPSS/releases).
If there is no RPM for your HPSS and OS versions, build one as described below.

## Building RPMs for your OS and HPSS Versions

Building requires GCC 8 or newer and these packages:
```shell
$ sudo dnf install make gcc autoconf automake libtool pkgconf-pkg-config \
      rpm-build openssl-devel jansson-devel libtirpc-devel \
      globus-connect-gridftp-server-devel hpss-lib-devel
```

`globus-connect-gridftp-server-devel` must be version 17.0 or newer from the
Globus repository; install the
[Globus repo RPM](https://downloads.globus.org/globus-connect-server/stable/installers/repo/rpm/globus-repo-latest.noarch.rpm)
first. The Globus Community Toolkit packages in EPEL (version 13.x) are not
compatible. `hpss-lib-devel` comes with the HPSS client installation.

To build the RPM, download the source for the latest release from the
[release page](https://github.com/globus/GridFTP-DSI-for-HPSS/releases),
extract it, and run this from the top of the source tree:
```shell
$ make -f Makefile.bootstrap release
```

The RPMs are copied into the current directory. They are built against the
HPSS installation that `/opt/hpss` points to. The build replaces
`~/.rpmmacros`; back it up first if you have your own.

## Development

From a git checkout, configure with debug flags, build, and run the unit
tests:
```shell
$ make -f Makefile.bootstrap develop
$ make
$ make check
```

`develop` configures against the HPSS installation at `/opt/hpss`. To use a
different one, run the configure step yourself:
```shell
$ autoreconf -i
$ CFLAGS="-Wall -ggdb3 -O2 -Werror=format-security" \
      ./configure --with-hpss=<path>
$ make
```

`develop` skips `autoreconf` if `configure` exists and `./configure` if
`Makefile` exists. To start over, run `git clean -f -d -x`. It deletes every
untracked file in the tree, so commit or save new files first.

To see recent changes to the code base, see the [ChangeLog](ChangeLog).

For how versions, branches and tags work, see [VERSIONING.md](VERSIONING.md).

## Support
For questions or problems with the HPSS Connector, contact
[support@globus.org](mailto:support@globus.org).
