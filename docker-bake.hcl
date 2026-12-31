# Every image that is published. To build one of them here:
#   docker buildx bake --load postgres-17
# The version comes from the environment, and without it the tags have none:
#   VERSION=0.11.0 docker buildx bake --print

variable "VERSION" { default = "" }
variable "REPOSITORY" { default = "ghcr.io/adnannazir/backup-guard" }

function "tags" {
  params = [names]
  result = flatten([for name in names : concat(
    ["${REPOSITORY}:${name}"],
    VERSION == "" ? [] : ["${REPOSITORY}:${VERSION}${name == "latest" ? "" : "-${name}"}"],
  )])
}

function "labels" {
  params = [title, licenses]
  result = {
    "org.opencontainers.image.title"         = "backup-guard for ${title}"
    "org.opencontainers.image.description"   = "Database backups that prove they can be restored"
    "org.opencontainers.image.documentation" = "https://github.com/adnannazir/backup-guard#readme"
    "org.opencontainers.image.version"       = VERSION
    "org.opencontainers.image.licenses"      = licenses
  }
}

group "default" {
  targets = ["postgres", "mysql", "mariadb"]
}

target "postgres" {
  name       = "postgres-${version}"
  matrix     = { version = ["14", "15", "16", "17", "18", "19"] }
  dockerfile = "Dockerfile"
  args       = { PG_MAJOR = version }
  # The drivers for Oracle and SQL Server need no programs, so any image would do.
  tags       = tags(version == "19" ? ["postgres-19", "oracle", "sqlserver", "latest"] : ["postgres-${version}"])
  labels     = labels("PostgreSQL ${version}", "MIT AND PostgreSQL")
}

target "mysql" {
  name       = "mysql-${replace(version, ".", "-")}"
  matrix     = { version = ["5.7", "8.0", "8.4", "9.7", "26.10"] }
  dockerfile = "Dockerfile.mysql"
  args       = { CLIENT = "mysql:${version}" }
  tags       = tags(["mysql-${version}"])
  labels     = labels("MySQL ${version}", "MIT AND GPL-2.0-only")
}

target "mariadb" {
  name       = "mariadb-${replace(version, ".", "-")}"
  matrix     = { version = ["10.11", "11.4", "11.8", "12.3"] }
  dockerfile = "Dockerfile.mysql"
  args       = { CLIENT = "mariadb:${version}" }
  tags       = tags(["mariadb-${version}"])
  labels     = labels("MariaDB ${version}", "MIT AND GPL-2.0-only")
}
