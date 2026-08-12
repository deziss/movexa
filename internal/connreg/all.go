// Package connreg exists purely for its import side effects: blank-importing
// it registers every compiled-in connector and transport (see
// docs/adr/0001-registry-not-so.md). cmd/movexa, cmd/movexad, and any test
// exercising real transfers should import this package blank:
//
//	import _ "github.com/deziss/movexa/internal/connreg"
package connreg

import (
	_ "github.com/deziss/movexa/connectors/azureblob"
	_ "github.com/deziss/movexa/connectors/docker"
	_ "github.com/deziss/movexa/connectors/drive"
	_ "github.com/deziss/movexa/connectors/dropbox"
	_ "github.com/deziss/movexa/connectors/elasticsearch"
	_ "github.com/deziss/movexa/connectors/ftp"
	_ "github.com/deziss/movexa/connectors/gcs"
	_ "github.com/deziss/movexa/connectors/local"
	_ "github.com/deziss/movexa/connectors/mongodb"
	_ "github.com/deziss/movexa/connectors/mysql"
	_ "github.com/deziss/movexa/connectors/nfs"
	_ "github.com/deziss/movexa/connectors/oci"
	_ "github.com/deziss/movexa/connectors/onedrive"
	_ "github.com/deziss/movexa/connectors/postgres"
	_ "github.com/deziss/movexa/connectors/proxmox"
	_ "github.com/deziss/movexa/connectors/pvc"
	_ "github.com/deziss/movexa/connectors/qemu"
	_ "github.com/deziss/movexa/connectors/redis"
	_ "github.com/deziss/movexa/connectors/s3"
	_ "github.com/deziss/movexa/connectors/sftp"
	_ "github.com/deziss/movexa/connectors/smb"
	_ "github.com/deziss/movexa/connectors/vmware"
	_ "github.com/deziss/movexa/connectors/webdav"

	_ "github.com/deziss/movexa/transports/croc"
	_ "github.com/deziss/movexa/transports/multipart"
	_ "github.com/deziss/movexa/transports/rsync"
	_ "github.com/deziss/movexa/transports/servercopy"
	_ "github.com/deziss/movexa/transports/stream"
)
