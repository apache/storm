/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "configuration.h"
#include "worker-launcher.h"
#include "oci/oci_launch_cmd.h"
#include "utils/file-utils.h"

#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>

#define TEST_ROOT "/tmp/test-worker-launcher"
#define DONT_TOUCH_FILE "dont-touch-me"
#define NM_LOCAL_DIRS       TEST_ROOT "/local-1," TEST_ROOT "/local-2," \
               TEST_ROOT "/local-3," TEST_ROOT "/local-4," TEST_ROOT "/local-5"
#define NM_LOG_DIRS         TEST_ROOT "/logdir_1," TEST_ROOT "/logdir_2," \
                            TEST_ROOT "/logdir_3," TEST_ROOT "/logdir_4"
#define ARRAY_SIZE 1000

static char* username = NULL;
static char* local_dirs = NULL;
static char* log_dirs = NULL;

/**
 * Run the command using the effective user id.
 * It can't use system, since bash seems to copy the real user id into the
 * effective id.
 */
void run(const char *cmd) {
  fflush(stdout);
  fflush(stderr);
  pid_t child = fork();
  if (child == -1) {
    printf("FAIL: failed to fork - %s\n", strerror(errno));
  } else if (child == 0) {
    char *cmd_copy = strdup(cmd);
    char *ptr;
    int words = 1;
    for(ptr = strchr(cmd_copy, ' ');  ptr; ptr = strchr(ptr+1, ' ')) {
      words += 1;
    }
    char **argv = malloc(sizeof(char *) * (words + 1));
    ptr = strtok(cmd_copy, " ");
    int i = 0;
    argv[i++] = ptr;
    while (ptr != NULL) {
      ptr = strtok(NULL, " ");
      argv[i++] = ptr;
    }
    if (execvp(argv[0], argv) != 0) {
      printf("FAIL: exec failed in child %s - %s\n", cmd, strerror(errno));
      exit(42);
    }
  } else {
    int status = 0;
    if (waitpid(child, &status, 0) <= 0) {
      printf("FAIL: failed waiting for child process %s pid %d - %s\n", 
	     cmd, child, strerror(errno));
      exit(1);
    }
    if (!WIFEXITED(status)) {
      printf("FAIL: process %s pid %d did not exit\n", cmd, child);
      exit(1);
    }
    if (WEXITSTATUS(status) != 0) {
      printf("FAIL: process %s pid %d exited with error status %d\n", cmd, 
	     child, WEXITSTATUS(status));
      exit(1);
    }
  }
}

int write_config_file(char *file_name) {
  FILE *file;
  file = fopen(file_name, "w");
  if (file == NULL) {
    printf("Failed to open %s.\n", file_name);
    return EXIT_FAILURE;
  }
  fprintf(file, "banned.users=bannedUser\n");
  fprintf(file, "min.user.id=%d\n",getuid());
  fclose(file);
  return 0;
}

void create_nm_roots(char ** nm_roots) {
  char** nm_root;
  for(nm_root=nm_roots; *nm_root != NULL; ++nm_root) {
    if (mkdir(*nm_root, 0755) != 0) {
      printf("FAIL: Can't create directory %s - %s\n", *nm_root,
             strerror(errno));
      exit(1);
    }
    char buffer[100000];
    sprintf(buffer, "%s/usercache", *nm_root);
    if (mkdir(buffer, 0755) != 0) {
      printf("FAIL: Can't create directory %s - %s\n", buffer,
             strerror(errno));
      exit(1);
    }
  }
}

void test_get_container_launcher_file() {
  char *expected_file = ("/tmp/launch_container.sh");
  char *app_dir = "/tmp";
  char *container_file =  get_container_launcher_file(app_dir);
  if (strcmp(container_file, expected_file) != 0) {
    printf("failure to match expected container file %s vs %s\n", container_file,
           expected_file);
    exit(1);
  }
  free(container_file);
}

void test_check_user() {
  printf("\nTesting test_check_user\n");
  struct passwd *user = check_user(username);
  if (user == NULL) {
    printf("FAIL: failed check for user %s\n", username);
    exit(1);
  }
  free(user);
  if (check_user("lp") != NULL) {
    printf("FAIL: failed check for system user lp\n");
    exit(1);
  }
  if (check_user("root") != NULL) {
    printf("FAIL: failed check for system user root\n");
    exit(1);
  }
}

void test_validate_container_id() {
  // well-formed: bare worker UUID and port-prefixed container id
  if (!validate_container_id("85afb30b-286e-4d32-ab7a-9d5aad89bb88")) {
    printf("FAIL: rejected valid worker id\n");
    exit(1);
  }
  if (!validate_container_id("6702-85afb30b-286e-4d32-ab7a-9d5aad89bb88")) {
    printf("FAIL: rejected valid container id\n");
    exit(1);
  }
  // ids with characters outside [0-9a-fA-F-], or of the wrong length, are rejected.
  // this one is a valid length (40) so it exercises the character check, not the length check.
  if (validate_container_id("6702-85afb30b-286e-4d32-ab7a-9d5aad89bZZ")) {
    printf("FAIL: accepted id with disallowed characters\n");
    exit(1);
  }
  if (validate_container_id("6702/85afb30b-286e-4d32-ab7a-9d5aad89bb88")) {
    printf("FAIL: accepted id containing a slash\n");
    exit(1);
  }
  if (validate_container_id("85afb30b-286e-4d32-ab7a-9d5aad89bb88-aaaaaaaa")) {
    printf("FAIL: accepted id that is too long\n");
    exit(1);
  }
  if (validate_container_id("")) {
    printf("FAIL: accepted empty id\n");
    exit(1);
  }
  if (validate_container_id("abc")) {
    printf("FAIL: accepted too-short id\n");
    exit(1);
  }
}

// Fail the test (with a message) unless the condition holds.
#define EXPECT(cond, msg) do { if (!(cond)) { printf("FAIL: %s\n", (msg)); exit(1); } } while (0)

// Path helpers used by is_valid_mount_source. No config needed.
void test_mount_path_helpers() {
  // has_relative_path_component: only real "." / ".." components count
  EXPECT(!has_relative_path_component("/data/storm"), "clean path flagged as relative");
  EXPECT(!has_relative_path_component("/data/storm/resolv.conf"), "clean nested path flagged as relative");
  EXPECT(has_relative_path_component("/data/../etc"), "'..' component not detected");
  EXPECT(has_relative_path_component("/data/./x"), "'.' component not detected");
  EXPECT(has_relative_path_component("/.."), "leading '..' not detected");
  EXPECT(has_relative_path_component("/a/b/.."), "trailing '..' not detected");
  EXPECT(!has_relative_path_component("/data/..storm"), "'..storm' wrongly treated as '..'");
  EXPECT(!has_relative_path_component("/data/storm."), "'storm.' wrongly treated as '.'");
  EXPECT(!has_relative_path_component(""), "empty path flagged as relative");

  // is_mount_source_under: whole-component containment
  EXPECT(is_mount_source_under("/data/storm/x", "/data/storm"), "path under allowed dir rejected");
  EXPECT(is_mount_source_under("/data/storm", "/data/storm"), "allowed dir itself rejected");
  EXPECT(is_mount_source_under("/data/storm/a/b", "/data/storm"), "deep path under allowed dir rejected");
  EXPECT(!is_mount_source_under("/data/storm-evil/x", "/data/storm"), "dir with shared name prefix accepted");
  EXPECT(!is_mount_source_under("/data/stormx", "/data/storm"), "prefix without separator accepted");
  EXPECT(is_mount_source_under("/data/storm/x", "/data/storm/"), "trailing slash in allowed dir not tolerated");
  EXPECT(is_mount_source_under("/data/storm", "/data/storm/"), "trailing slash vs equal path not tolerated");
  EXPECT(!is_mount_source_under("/data", "/data/storm"), "parent of allowed dir accepted");
  EXPECT(!is_mount_source_under("/etc/passwd", "/data/storm"), "unrelated path accepted");
}

// is_valid_mount_source resolves paths with realpath and reads global config, so it needs a real
// tree and is run via run_test_in_child to keep read_config from leaking into later tests. The
// rejected cases print to stderr, which is expected.
void test_mount_source_allowed_dirs() {
  // A real tree, since is_valid_mount_source now resolves with realpath:
  //   .../allowed            an allow-listed directory
  //   .../allowed/real.conf  a real file under it
  //   .../allowed/escape     a symlink under it that points outside it
  //   .../allowed-evil       a sibling whose name shares the prefix
  //   .../outside/secret     a file outside every allowed directory
  const char* base      = TEST_ROOT "/mounts";
  const char* allowed   = TEST_ROOT "/mounts/allowed";
  const char* real_conf = TEST_ROOT "/mounts/allowed/real.conf";
  const char* escape    = TEST_ROOT "/mounts/allowed/escape";
  const char* evil      = TEST_ROOT "/mounts/allowed-evil";
  const char* outside   = TEST_ROOT "/mounts/outside";
  const char* secret    = TEST_ROOT "/mounts/outside/secret";

  EXPECT(mkdir(base, 0755) == 0 || errno == EEXIST, "could not create mounts base");
  EXPECT(mkdir(allowed, 0755) == 0 || errno == EEXIST, "could not create allowed dir");
  EXPECT(mkdir(evil, 0755) == 0 || errno == EEXIST, "could not create sibling dir");
  EXPECT(mkdir(outside, 0755) == 0 || errno == EEXIST, "could not create outside dir");
  FILE* rc = fopen(real_conf, "w");
  EXPECT(rc != NULL, "could not create real.conf");
  fclose(rc);
  FILE* sc = fopen(secret, "w");
  EXPECT(sc != NULL, "could not create secret");
  fclose(sc);
  EXPECT(symlink(secret, escape) == 0 || errno == EEXIST, "could not create escaping symlink");

  const char* cfg = TEST_ROOT "/mount-allowed.cfg";
  FILE* f = fopen(cfg, "w");
  EXPECT(f != NULL, "could not write mount-allowed.cfg");
  fprintf(f, "min.user.id=%d\n", getuid());
  fprintf(f, "worker.launcher.oci.allowed.mount.source.dirs=%s\n", allowed);
  fclose(f);
  read_config(cfg);

  EXPECT(is_valid_mount_source(allowed), "allowed dir itself rejected");
  EXPECT(is_valid_mount_source(real_conf), "real path under allowed dir rejected");
  // the key case: a symlink under the allowed dir that resolves outside it must be rejected
  EXPECT(!is_valid_mount_source(escape), "symlink resolving outside the allowed dir accepted");
  EXPECT(!is_valid_mount_source(secret), "path outside all allowed dirs accepted");
  EXPECT(!is_valid_mount_source(evil), "sibling dir with shared name prefix accepted");
  EXPECT(!is_valid_mount_source(TEST_ROOT "/mounts/does-not-exist"), "unresolvable source accepted");
  EXPECT(!is_valid_mount_source("relative/path"), "non-absolute path accepted");

  // With no directories configured, every source is rejected.
  const char* cfg_none = TEST_ROOT "/mount-none.cfg";
  f = fopen(cfg_none, "w");
  EXPECT(f != NULL, "could not write mount-none.cfg");
  fprintf(f, "min.user.id=%d\n", getuid());
  fclose(f);
  read_config(cfg_none);

  EXPECT(!is_valid_mount_source(allowed), "source accepted with no directories configured");
}

void test_check_configuration_permissions() {
  printf("\nTesting check_configuration_permissions\n");
  if (check_configuration_permissions("/etc/passwd") != 0) {
    printf("FAIL: failed permission check on /etc/passwd\n");
    exit(1);
  }
  if (check_configuration_permissions(TEST_ROOT) == 0) {
    printf("FAIL: failed permission check on %s\n", TEST_ROOT);
    exit(1);
  }
}

void run_test_in_child(const char* test_name, void (*func)()) {
  printf("\nRunning test %s in child process\n", test_name);
  fflush(stdout);
  fflush(stderr);
  pid_t child = fork();
  if (child == -1) {
    printf("FAIL: fork failed\n");
    exit(1);
  } else if (child == 0) {
    func();
    exit(0);
  } else {
    int status = 0;
    if (waitpid(child, &status, 0) == -1) {
      printf("FAIL: waitpid %d failed - %s\n", child, strerror(errno));
      exit(1);
    }
    if (!WIFEXITED(status)) {
      printf("FAIL: child %d didn't exit - %d\n", child, status);
      exit(1);
    }
    if (WEXITSTATUS(status) != 0) {
      printf("FAIL: child %d exited with bad status %d\n",
	     child, WEXITSTATUS(status));
      exit(1);
    }
  }
}

void test_signal_container() {
  printf("\nTesting signal_container\n");
  fflush(stdout);
  fflush(stderr);
  pid_t child = fork();
  if (child == -1) {
    printf("FAIL: fork failed\n");
    exit(1);
  } else if (child == 0) {
    if (change_user(user_detail->pw_uid, user_detail->pw_gid) != 0) {
      exit(1);
    }
    sleep(3600);
    exit(0);
  } else {
    printf("Child container launched as %d\n", child);
    if (signal_container_as_user(username, child, SIGQUIT) != 0) {
      exit(1);
    }
    int status = 0;
    if (waitpid(child, &status, 0) == -1) {
      printf("FAIL: waitpid failed - %s\n", strerror(errno));
      exit(1);
    }
    if (!WIFSIGNALED(status)) {
      printf("FAIL: child wasn't signalled - %d\n", status);
      exit(1);
    }
    if (WTERMSIG(status) != SIGQUIT) {
      printf("FAIL: child was killed with %d instead of %d\n", 
	     WTERMSIG(status), SIGQUIT);
      exit(1);
    }
  }
}

void test_signal_container_group() {
  printf("\nTesting group signal_container\n");
  fflush(stdout);
  fflush(stderr);
  pid_t child = fork();
  if (child == -1) {
    printf("FAIL: fork failed\n");
    exit(1);
  } else if (child == 0) {
    setpgrp();
    if (change_user(user_detail->pw_uid, user_detail->pw_gid) != 0) {
      exit(1);
    }
    sleep(3600);
    exit(0);
  }
  printf("Child container launched as %d\n", child);
  if (signal_container_as_user(username, child, SIGKILL) != 0) {
    exit(1);
  }
  int status = 0;
  if (waitpid(child, &status, 0) == -1) {
    printf("FAIL: waitpid failed - %s\n", strerror(errno));
    exit(1);
  }
  if (!WIFSIGNALED(status)) {
    printf("FAIL: child wasn't signalled - %d\n", status);
    exit(1);
  }
  if (WTERMSIG(status) != SIGKILL) {
    printf("FAIL: child was killed with %d instead of %d\n", 
	   WTERMSIG(status), SIGKILL);
    exit(1);
  }
}

// get_values must return an independently owned, NULL-terminated array for any
// value, including ones with leading, trailing, or only delimiters, so that
// free_values can release it without freeing an interior pointer of the parsed
// buffer. Run in a child (via run_test_in_child) so the temporary config that
// read_config installs does not leak into later tests.
void test_get_values_degenerate() {
  const char* cfg = TEST_ROOT "/get-values.cfg";
  FILE* f = fopen(cfg, "w");
  if (f == NULL) {
    printf("FAIL: could not write %s\n", cfg);
    exit(1);
  }
  fprintf(f, "test.values.normal=a,b,c\n");
  fprintf(f, "test.values.leading=,a,b\n");
  fprintf(f, "test.values.trailing=a,b,\n");
  fprintf(f, "test.values.only.delims=,,\n");
  fclose(f);
  read_config(cfg);

  char** v = get_values("test.values.normal");
  if (v == NULL || v[0] == NULL || strcmp(v[0], "a") != 0
      || v[1] == NULL || strcmp(v[1], "b") != 0
      || v[2] == NULL || strcmp(v[2], "c") != 0 || v[3] != NULL) {
    printf("FAIL: get_values did not return [a,b,c] for a normal value\n");
    exit(1);
  }
  free_values(v);

  // A leading delimiter makes the first token an interior pointer of the parsed
  // buffer; get_values must still yield [a,b] and free_values must not choke.
  v = get_values("test.values.leading");
  if (v == NULL || v[0] == NULL || strcmp(v[0], "a") != 0
      || v[1] == NULL || strcmp(v[1], "b") != 0 || v[2] != NULL) {
    printf("FAIL: get_values did not return [a,b] for a leading-delimiter value\n");
    exit(1);
  }
  free_values(v);

  v = get_values("test.values.trailing");
  if (v == NULL || v[0] == NULL || strcmp(v[0], "a") != 0
      || v[1] == NULL || strcmp(v[1], "b") != 0 || v[2] != NULL) {
    printf("FAIL: get_values did not return [a,b] for a trailing-delimiter value\n");
    exit(1);
  }
  free_values(v);

  // Only delimiters: an empty but NULL-terminated array, not an unterminated one.
  v = get_values("test.values.only.delims");
  if (v == NULL || v[0] != NULL) {
    printf("FAIL: get_values did not return an empty terminated array for a delimiter-only value\n");
    exit(1);
  }
  free_values(v);

  printf("get_values degenerate-value handling OK\n");
}

// config.json for runc is written with write_file. It must never write through
// something that is already at the path.
void test_write_file_does_not_follow_links() {
  const char* target = TEST_ROOT "/write-file-target";
  const char* link = TEST_ROOT "/write-file-link";
  const char* created = TEST_ROOT "/write-file-new";
  FILE* f = fopen(target, "w");
  EXPECT(f != NULL, "could not create target");
  fputs("original", f);
  fclose(f);
  EXPECT(symlink(target, link) == 0, "could not create link");

  EXPECT(!write_file(link, "changed", 7), "wrote through a symbolic link");
  EXPECT(!write_file(target, "changed", 7), "overwrote an existing file");
  char* content = read_file_to_string(target);
  EXPECT(content != NULL && strcmp(content, "original") == 0, "target was modified");
  free(content);

  EXPECT(write_file(created, "data", 4), "could not write a new file");
  struct stat st;
  EXPECT(stat(created, &st) == 0 && (st.st_mode & 0077) == 0, "new file accessible by others");
  content = read_file_to_string(created);
  EXPECT(content != NULL && strcmp(content, "data") == 0, "wrong content in new file");
  free(content);
  printf("write_file link handling OK\n");
}

// oci_launch_cmd_matches_user backs the check in main.c that a launch command
// file's username matches the user the worker-launcher was invoked for.
void test_oci_launch_cmd_matches_user() {
  oci_launch_cmd olc;
  memset(&olc, 0, sizeof(olc));
  olc.username = "alice";
  EXPECT(oci_launch_cmd_matches_user(&olc, "alice"), "matching username rejected");
  EXPECT(!oci_launch_cmd_matches_user(&olc, "bob"), "mismatched username accepted");
  olc.username = NULL;
  EXPECT(!oci_launch_cmd_matches_user(&olc, "alice"), "command with no username accepted");
  EXPECT(!oci_launch_cmd_matches_user(NULL, "alice"), "null command accepted");
}

// Write a launch command file that is valid except for the bind-mount source,
// which is set to mount_source.
static void write_olc_file(const char* path, const char* mount_source) {
  FILE* f = fopen(path, "w");
  EXPECT(f != NULL, "could not write launch command file");
  fprintf(f,
    "{\n"
    "  \"username\": \"olcuser\",\n"
    "  \"containerId\": \"85afb30b-286e-4d32-ab7a-9d5aad89bb88\",\n"
    "  \"pidFile\": \"" TEST_ROOT "/olc/pid\",\n"
    "  \"containerScriptPath\": \"" TEST_ROOT "/olc/script.sh\",\n"
    "  \"reapLayerKeepCount\": 0,\n"
    "  \"layers\": [ { \"mediaType\": \"application/vnd.squashfs\", \"path\": \"/layer\" } ],\n"
    "  \"ociRuntimeConfig\": {\n"
    "    \"linux\": { \"cgroupsPath\": \"/storm\" },\n"
    "    \"process\": { \"args\": [\"/bin/true\"], \"cwd\": \"/\", \"env\": [\"A=B\"] },\n"
    "    \"mounts\": [ { \"type\": \"bind\", \"source\": \"%s\", \"destination\": \"/dst\", \"options\": [\"rbind\", \"rprivate\"] } ]\n"
    "  }\n"
    "}\n", mount_source);
  fclose(f);
}

// parse_oci_launch_cmd runs the bind-mount allow-list check (is_valid_mount ->
// is_valid_mount_source) as part of validation, so a launch command whose mount
// source is outside the configured directories must fail to parse. The source
// is resolved with realpath, so build a real tree; run in a child so the
// temporary config does not leak into later tests.
void test_oci_parse_launch_cmd_mounts() {
  const char* base     = TEST_ROOT "/olc";
  const char* allowed  = TEST_ROOT "/olc/allowed";
  const char* good_src = TEST_ROOT "/olc/allowed/mount.conf";
  const char* bad_src  = TEST_ROOT "/olc/outside.conf";
  EXPECT(mkdir(base, 0755) == 0 || errno == EEXIST, "could not create olc base");
  EXPECT(mkdir(allowed, 0755) == 0 || errno == EEXIST, "could not create allowed dir");
  FILE* g = fopen(good_src, "w"); EXPECT(g != NULL, "could not create mount.conf"); fclose(g);
  FILE* b = fopen(bad_src, "w"); EXPECT(b != NULL, "could not create outside.conf"); fclose(b);

  const char* cfg = TEST_ROOT "/olc/wl.cfg";
  FILE* c = fopen(cfg, "w");
  EXPECT(c != NULL, "could not write wl.cfg");
  fprintf(c, "min.user.id=%d\n", getuid());
  fprintf(c, "worker.launcher.oci.allowed.mount.source.dirs=%s\n", allowed);
  fclose(c);
  read_config(cfg);

  const char* good_cmd = TEST_ROOT "/olc/good.json";
  const char* bad_cmd  = TEST_ROOT "/olc/bad.json";
  write_olc_file(good_cmd, good_src);
  write_olc_file(bad_cmd, bad_src);

  oci_launch_cmd* olc = parse_oci_launch_cmd(good_cmd);
  EXPECT(olc != NULL, "launch command with an allowed mount source rejected");
  free_oci_launch_cmd(olc);

  // the key case: the mount hookup must reject a source outside the allowed dirs
  olc = parse_oci_launch_cmd(bad_cmd);
  EXPECT(olc == NULL, "launch command with a mount source outside the allowed dirs accepted");

  printf("parse_oci_launch_cmd mount-source enforcement OK\n");
}

int main(int argc, char **argv) {
  LOGFILE = stdout;
  ERRORFILE = stderr;
  int my_username = 0;

  // clean up any junk from previous run
  if (system("chmod -R u=rwx " TEST_ROOT "; rm -fr " TEST_ROOT) != 0) {
    printf("WARNING: could not clean up previous test directory\n");
  }
  
  if (mkdirs(TEST_ROOT "/logs/userlogs", 0755) != 0) {
    exit(1);
  }
  
  if (write_config_file(TEST_ROOT "/test.cfg") != 0) {
    exit(1);
  }
  read_config(TEST_ROOT "/test.cfg");

  local_dirs = (char *) malloc (sizeof(char) * ARRAY_SIZE);
  strcpy(local_dirs, NM_LOCAL_DIRS);
  log_dirs = (char *) malloc (sizeof(char) * ARRAY_SIZE);
  strcpy(log_dirs, NM_LOG_DIRS);

  create_nm_roots(extract_values_delim(local_dirs, ","));

  if (getuid() == 0 && argc == 2) {
    username = argv[1];
  } else {
    username = strdup(getpwuid(getuid())->pw_name);
    my_username = 1;
  }
  set_launcher_uid(geteuid(), getegid());

  if (set_user(username)) {
    exit(1);
  }

  printf("\nStarting tests\n");

  printf("\nTesting get_container_launcher_file()\n");
  test_get_container_launcher_file();

  printf("\nTesting check_configuration_permissions()\n");
  test_check_configuration_permissions();

  printf("\nTesting check_user()\n");
  test_check_user();

  printf("\nTesting validate_container_id()\n");
  test_validate_container_id();

  // the tests that change user need to be run in a subshell, so that
  // when they change user they don't give up our privs
  printf("\nTesting mount path helpers\n");
  test_mount_path_helpers();

  printf("\nTesting write_file\n");
  test_write_file_does_not_follow_links();

  printf("\nTesting oci_launch_cmd_matches_user\n");
  test_oci_launch_cmd_matches_user();

  run_test_in_child("test_mount_source_allowed_dirs", test_mount_source_allowed_dirs);
  run_test_in_child("test_oci_parse_launch_cmd_mounts", test_oci_parse_launch_cmd_mounts);

  run_test_in_child("test_signal_container", test_signal_container);
  run_test_in_child("test_signal_container_group", test_signal_container_group);
  run_test_in_child("test_get_values_degenerate", test_get_values_degenerate);

  if (seteuid(0) != 0) {
    printf("WARNING: unable to reacquire root - %s\n", strerror(errno));
  }
  run("rm -fr " TEST_ROOT);
  printf("\nFinished tests\n");

  if (my_username) {
    free(username);
  }
  free_configurations();
  return 0;
}
