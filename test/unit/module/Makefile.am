include ../../../source/module/Makefile.rules

check_PROGRAMS = \
	test_config  \
	test_hpss    \
	test_pio     \
	test_staging \
	test_utils

TESTS = $(check_PROGRAMS)

FRAMEWORK = $(top_srcdir)/test/framework
MODULE= $(top_srcdir)/source/module

# -rdynamic forces the DSI to use our mocks
AM_CPPFLAGS=            \
	$(MODULE_CPP_FLAGS) \
	-I$(FRAMEWORK)      \
	-I$(MODULE)         \
	-ggdb3              \
	-rdynamic           \
	-DMODULE="\"$(MODULE)/.libs/libglobus_gridftp_server_hpss_real.so\""

AM_CFLAGS= \
	$(MODULE_C_FLAGS)

AM_LDFLAGS=$(MODULE_LD_FLAGS) -ldl -rdynamic

test_pio_SOURCES =  \
	driver.c        \
	driver.h        \
	gridftp_mocks.c \
	hpss_mocks.c    \
	test_pio.c

test_pio_LDADD = $(FRAMEWORK)/libframework.a

test_config_SOURCES = driver.c driver.h test_config.c
test_config_LDADD = $(FRAMEWORK)/libframework.a

test_hpss_SOURCES = driver.c driver.h test_hpss.c
test_hpss_LDADD = $(FRAMEWORK)/libframework.a -lglobus_gridftp_server -lglobus_common

test_utils_SOURCES = driver.c driver.h test_utils.c
test_utils_LDADD = $(FRAMEWORK)/libframework.a

test_staging_SOURCES = driver.c driver.h test_staging.c
test_staging_LDADD = $(FRAMEWORK)/libframework.a -lglobus_gridftp_server -lglobus_common
