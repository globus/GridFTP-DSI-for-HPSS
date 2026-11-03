## About
GridFTP-DSI-for-HPSS is a Globus Connect Server Connector which allows HPSS administrators to create Globus Endpoints for HPSS installations. 

## Installation
If you are an admin planning to install the HPSS connector for production use,
go to the
[official docs](https://docs.globus.org/premium-storage-connectors/v5.4/hpss/)
for the most recent installation instructions. 

When possible, RPMs for supported platforms are attached to each release on
the [release page](https://github.com/globus/GridFTP-DSI-for-HPSS/releases).
If there is no RPM for your HPSS and OS versions, build one as described below.

## Building RPMs for your OS and HPSS Versions

RPM building and development require these packages:
* make
* gcc
* autoconf
* automake
* libtool
* rpm-build
* openssl
* globus-gridftp-server-devel
* libtirpc-devel
* hpss-lib-devel

I highly recommend building the RPM from source distributions available on the [release page](https://github.com/globus/GridFTP-DSI-for-HPSS/releases). Download the source for the latest release, extracts its contents then from within the source directory build the RPM:
```shell
$ make -f Makefile.bootstrap release
```

## Development

```shell
$ git clean -f -d -x
$ make -f Makefile.bootstrap develop
```

To see recent changes to the code base, see the [ChangeLog](ChangeLog).

For how versions, branches and tags work, see [VERSIONING.md](VERSIONING.md).

## Support
For questions or problems with the HPSS Connector, contact
[support@globus.org](mailto:support@globus.org).
