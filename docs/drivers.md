# Driver capabilities

This reference describes the Go modules in this checkout. Each Driver page
covers the native configuration and guarantees of its Go integration. Use the
[file service specification](specification.md) for shared semantics and the
[Core contribution guide](../CONTRIBUTING.md) to change a Driver.

For connection methods shipped with the command-line tool, use the
[CLI source guide](https://github.com/nostalume/mountweave-cli/blob/main/docs/sources.md).

## Behaviors by driver

Every listed driver supports `Stat`, `List` and ordinary streaming `Open` for the
scope shown. The stream can be a `Copy` source. Range reads depend on the native
response. FTP and CodeArts Repo return complete bodies on range requests.
Google Drive, Feishu and Tencent Docs do the same for document exports.

**Create** adds a new file through `Write`. **Publish** commits after receiving
the complete input and can replace a file where supported. **Subtree** selects
explicit recursive removal. A dash means the driver is read-only. Batches,
tree operations and cross-mount Copy use these capabilities. Cross-mount Move
also requires safe source deletion.

### Filesystems, protocols and object stores

| Driver | Read scope and extra capabilities | Changes |
| --- | --- | --- |
| [Local](../drivers/local/doc.go) | Rooted filesystem, byte ranges, LSTAT, bound reads and live editing on supported platforms | Create, staged Publish, Mkdir, typed removal and same-mount Move |
| [FTP](../drivers/ftp/README.md) | FTP or FTPS directory, complete-body range fallback | Mkdir |
| [SFTP](../drivers/sftp/README.md) | SSH filesystem tree and byte ranges | Create, Mkdir |
| [SMB](../drivers/smb/README.md) | Share or subdirectory, exact name lookup and byte ranges | Create, Mkdir |
| [WebDAV](../drivers/webdav/README.md) | HTTPS collection with standard or supported vendor pagination | Create, Mkdir and Subtree where the server supports the native operation |
| [S3](../drivers/s3/README.md) | Exact keys and tree view, byte ranges, native conditions and pinned versions where available | Create, buffered Publish and continuation, directory markers, file removal and Subtree. Check the service profile |
| [Azure Blob](../drivers/azureblob/README.md) | Exact keys, versions, native read conditions and start/end ranges | Create and Publish for block blobs with a write budget, plus conditional removal of the current key |
| [Bunny Storage](../drivers/bunny/README.md) | REST storage zone directory and actual ranges | Subtree |
| [UPYUN USS](../drivers/upyun/README.md) | Service directory and actual ranges | Mkdir and synchronous Remove |
| [Pool](../drivers/pool/README.md) | Logical filesystem across members, pinned reads and bound directory scopes | Create, Publish, Mkdir, Remove and Move, with pool generation conditions |

### Chinese cloud drives

| Driver | Read scope and extra capabilities | Changes |
| --- | --- | --- |
| [Aliyun Drive Open](../drivers/alipan/README.md) | Authorized root or folder. Frozen files remain visible, with content reads refused | Optional known-length Create, Mkdir, file removal, Subtree, same-parent rename and same-name file move. Coordinate concurrent same-name Mkdir in the host |
| [Aliyun Drive website](../drivers/alipan/README.md#website-publication) | Resource-drive folder in a host-supplied website session. Metadata, listings and original-file reads | With separate staging enabled, known-length exclusive Write and Publish, Mkdir, single-file move and rename, and file trash |
| [BabelBird](../drivers/babelbird/README.md) | Enterprise or personal space, with optional subdirectory | — |
| [Baidu Netdisk Open](../drivers/baidupan/README.md) | App-authorized directory and ordinary downloads | Mkdir and Create. Larger uploads require a stable replayable source |
| [Baidu Netdisk website](../drivers/baidupan/README.md) | Browser-authorized directory and original files. The personal drive root can list the recycle bin | — |
| [DingTalk Drive](../drivers/dingtalkdrive/README.md) | Approved space and folder for the configured operator | — |
| [Fangcloud](../drivers/fangcloud/README.md) | Authorized personal space or folder | — |
| [FEB Box](../drivers/febbox/README.md) | Authorized own disk or private folder, with paged listing and original-file ranges | — |
| [Feishu Drive](../drivers/feishudrive/README.md) | Folder, uploaded originals and optional document exports | Optional recycling of one uploaded file |
| [Gokuai](../drivers/gokuai/README.md) | Enterprise library or selected path | — |
| [Guangya Pan](../drivers/guangyapan/README.md) | Authorized root or folder, signed originals and actual ranges | Exclusive directory creation, same-directory file rename and file moves into a directory with website authentication |
| [Huawei Drive Kit](../drivers/huaweidrive/README.md) | Personal drive. `Stat` and `Open` accept a known version ID with history access | — |
| [KDocs](../drivers/kdocs/README.md) | Personal My Documents or a selected folder | — |
| [KooDrive](../drivers/koodrive/README.md) | Individual, department or group space | Optional Mkdir and known-length Create in the individual space |
| [China Mobile Cloud](../drivers/mobilepan/README.md) | Personal drive. Metadata, paged listing and original-file reads with ranges. Library access through a registered application or a website session. The development version lists recycled entries at the website personal root | Exclusive Mkdir, single-part Create for nonempty files, same-directory file rename, file moves into a directory and confirmed single-file removal with website authentication |
| [115 Open](../drivers/pan115/README.md) | Authorized root or folder, ordinary unencrypted files and actual ranges. A personal account root supports recycle-bin listing | — |
| [115 website](../drivers/pan115/README.md) | Protected browser session, native pages and sequential original-file reads. The development version lists recycled entries at the personal root | Single regular-file recycle in the development version |
| [123 Cloud Drive website](../drivers/pan123/README.md#website-connection) | Development candidate. Protected website session, directory pages and originals eligible for ordinary download | Same-directory single-file rename, file moves into a directory and ordinary file recycling |
| [123 Open](../drivers/pan123/README.md) | Account tree, ordinary downloads and optional direct links for authorized directories | Optional Mkdir, single-file recycling and Create through single-step or multipart upload |
| [Alibaba Cloud PDS](../drivers/pdsshare/README.md) | Authorized standard drive or received share | — |
| [Quark Cloud Drive](../drivers/quark/README.md) | Authorized drive or subdirectory, paged listing, original files and actual byte ranges. Open API and website session support | Single regular-file recycling with website authentication in the development version |
| [UC Cloud Drive](../drivers/uc/README.md) | Authenticated website folder, native pagination, original attachments and exact single byte ranges | Single regular-file recycling in the development version |
| [LanZou Cloud](../drivers/lanzou/README.md) | Authenticated website folder, native listing, and original-file downloads through supported existing shares. Reports actual byte ranges or complete originals | Single regular-file recycling in the development version |
| [Teambition](../drivers/teambition/README.md) | Approved enterprise project collection and its original files | — |
| [Tencent Docs](../drivers/tencentdocs/README.md) | Authorized folder and optional asynchronous document export | — |
| [Tianyi Personal Cloud](../drivers/tianyipan/README.md) | Personal website session, native paging and ordinary single-file downloads. The development Driver lists the recycle bin at the personal drive root | Same-directory regular-file rename and single-file recycling in the development version |
| [Tencent Cloud SMH](../drivers/tencentsmh/README.md) | Tenant space or recipient share, with signed downloads | — |
| [WeCom Wedrive](../drivers/wecomdrive/README.md) | Approved space folder and uploaded originals. Online documents appear in listings | — |
| [Tencent Weiyun](../drivers/weiyun/README.md) | Official MCP personal root or selected subfolder, with ordinary downloads | — |
| [WPS 365](../drivers/wps365/README.md) | Authorized enterprise drive or folder and ordinary downloads | Optional Mkdir and single-file removal |
| [WUYING Drive](../drivers/wuyingdrive/README.md) | Assigned personal or team space and signed downloads | — |
| [360 AI Cloud Disk](../drivers/yunpan360/README.md) | Official MCP personal root and ordinary downloads | — |

### Other file, content and repository sources

| Driver | Read scope and extra capabilities | Changes |
| --- | --- | --- |
| [AtomGit](../drivers/atomgit/README.md) | Fixed commit and optional subtree. Raw blobs include Git LFS pointers | — |
| [Autoindex](../drivers/autoindex/README.md) | HTTPS Nginx JSON directory listing and files | — |
| [Box](../drivers/box/README.md) | Authorized folder and ordinary files. Web links appear in listings. The account root supports recycle-bin listing | — |
| [Cloudreve](../drivers/cloudreve/README.md) | Authorized Cloudreve V4 directory and ordinary files | Optional Create and durable continuation for the supported OneDrive upload workflow |
| [CNB Releases](../drivers/cnbreleases/README.md) | Uploaded assets of a selected release | — |
| [CodeArts Repo](../drivers/codeartsrepo/README.md) | Fixed commit and optional subtree, with raw Git blobs | — |
| [Dropbox](../drivers/dropbox/README.md) | Personal or team root, ordinary files and optional explicit exports | Optional Create, same-mount Move with exact or native directory placement, and single-file Trash with a native revision check |
| [Emby](../drivers/emby/README.md) | Selected media tree and downloadable originals | — |
| [GitHub Releases](../drivers/githubreleases/README.md) | Uploaded assets of a selected release | — |
| [GitHub Repo](../drivers/githubrepo/README.md) | Fixed Git tree, raw blobs and actual ranges | — |
| [Google Drive](../drivers/googledrive/README.md) | Authorized folder or shared drive, ordinary files and configured exports. A shared drive root supports recycle-bin listing | — |
| [Google Photos](../drivers/googlephotos/README.md) | App-created album and its available download representation | — |
| [Graph Drive](../drivers/graphdrive/README.md) | Authorized drive, folder or share | Mkdir, optional Create, exclusive Publish, durable upload continuation and single-file Trash on ordinary mounts |
| [CloudFlare ImgBed](../drivers/imgbed/README.md) | Indexed deployment folder and ordinary files | — |
| [IPFS](../drivers/ipfs/README.md) | Fixed UnixFS directory CID through a trusted Kubo endpoint | — |
| [MediaFire](../drivers/mediafire/README.md) | Authorized folder and files with eligible native download links. The website My Files root can list recycled entries | Exclusive Mkdir, optional staged Create for nonempty files, file moves into a directory, regular-file recycling and explicit subtree recycling with website authentication |
| [PikPak](../drivers/pikpak/README.md) | Read-only PAT, account root or selected folder, native pagination and original-file ranges | — |
| [Misskey](../drivers/misskey/README.md) | Selected account folder and downloadable entries | — |
| [Seafile](../drivers/seafile/README.md) | Authorized library or directory | — |
| [Teldrive](../drivers/teldrive/README.md) | Active directory and ordinary files from the supported deployment | — |
| [URL tree](../drivers/urltree/README.md) | Explicit HTTPS directory and file URLs | — |
| [Yandex Disk](../drivers/yandex/README.md) | Authorized path and ordinary files. Personal drive root supports recycle-bin listing | Mkdir, Subtree |

## Browser adapters

The browser adapters connect a dedicated website session to the corresponding
Driver's file operations. See [Baidu CDP transport](../drivers/baidupan/cdp/README.md)
for a standalone adapter reference. The [115](../drivers/pan115/README.md),
[123 Cloud Drive](../drivers/pan123/README.md) and [Quark](../drivers/quark/README.md)
Driver pages describe their website contracts. The
[Quark CDP adapter](../drivers/quark/cdp/transfer.go) lives in a separate Go module
and supplies the original-file transfer for the CLI's browser connection.
