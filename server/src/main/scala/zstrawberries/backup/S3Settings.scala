// Where off-site backups go (docs/backups.md): an S3 bucket at AWS, or any S3-compatible
// store (MinIO, Cloudflare R2, Ceph, ...). Read from the environment; off without a bucket.
package zstrawberries.backup

import java.net.URI

final case class S3Settings(
    endpoint: URI,  // https://s3.eu-central-1.amazonaws.com, http://minio:9000, ...
    region: String, // us-east-1, eu-central-1; "auto" for R2
    bucket: String,
    prefix: String,     // keys start with <prefix>/<org>/<node>/
    pathStyle: Boolean, // http://host/bucket/key (MinIO, R2) or http://bucket.host/key (AWS)
    accessKey: String,
    secretKey: String,
    sessionToken: Option[String],
    everyMinutes: Int, // scheduled backups; 0: only on demand
    keep: Int,         // newest complete backups kept per node
    keepDays: Int      // and none older than this many days (0: no age limit)
):
  /** Where backups go, for logs and the dashboard; never the credentials. */
  def target: String = s"s3://$bucket/$prefix at ${endpoint.getHost}"

  override def toString: String = s"S3Settings($target, region $region)"

object S3Settings:
  /** None when no bucket is set (backups off); Left with a message when settings are wrong. */
  def fromEnv(env: Map[String, String] = sys.env): Either[String, Option[S3Settings]] =
    def get(name: String) = env.get(name).map(_.trim).filter(_.nonEmpty)
    def int(name: String, default: Int) =
      get(name).fold[Either[String, Int]](Right(default))(v =>
        v.toIntOption.filter(_ >= 0).toRight(s"$name must be a whole number of 0 or more, not '$v'")
      )
    get("ZSTRAWBERRIES_BACKUP_S3_BUCKET") match
      case None => Right(None)
      case Some(bucket) =>
        val region =
          get("ZSTRAWBERRIES_BACKUP_S3_REGION").orElse(get("AWS_REGION")).getOrElse("us-east-1")
        val endpoint =
          get("ZSTRAWBERRIES_BACKUP_S3_ENDPOINT").getOrElse(s"https://s3.$region.amazonaws.com")
        val access = get("ZSTRAWBERRIES_BACKUP_S3_ACCESS_KEY_ID").orElse(get("AWS_ACCESS_KEY_ID"))
        val secret =
          get("ZSTRAWBERRIES_BACKUP_S3_SECRET_ACCESS_KEY").orElse(get("AWS_SECRET_ACCESS_KEY"))
        for
          uri   <- parseEndpoint(endpoint)
          every <- int("ZSTRAWBERRIES_BACKUP_EVERY_MINUTES", 60)
          keep  <- int("ZSTRAWBERRIES_BACKUP_KEEP", 24)
          days  <- int("ZSTRAWBERRIES_BACKUP_KEEP_DAYS", 0)
          _     <- Either.cond(keep >= 1, (), "ZSTRAWBERRIES_BACKUP_KEEP must be at least 1")
          a <- access.toRight(
            "backups to S3 need AWS_ACCESS_KEY_ID (or ZSTRAWBERRIES_BACKUP_S3_ACCESS_KEY_ID)"
          )
          s <- secret.toRight("backups to S3 need AWS_SECRET_ACCESS_KEY " +
            "(or ZSTRAWBERRIES_BACKUP_S3_SECRET_ACCESS_KEY)")
          style = get("ZSTRAWBERRIES_BACKUP_S3_PATH_STYLE").map(_.toLowerCase) match
            case Some("true" | "on" | "yes" | "1")  => true
            case Some("false" | "off" | "no" | "0") => false
            case _ => !uri.getHost.endsWith("amazonaws.com") // MinIO and R2 want path style
          prefix = get("ZSTRAWBERRIES_BACKUP_S3_PREFIX").getOrElse("z-strawberries").stripPrefix(
            "/"
          ).stripSuffix("/")
        yield Some(S3Settings(
          uri,
          region,
          bucket,
          prefix,
          style,
          a,
          s,
          get("ZSTRAWBERRIES_BACKUP_S3_SESSION_TOKEN").orElse(get("AWS_SESSION_TOKEN")),
          every,
          keep,
          days
        ))

  private def parseEndpoint(text: String): Either[String, URI] =
    try
      val uri = URI.create(text.stripSuffix("/"))
      if Set("http", "https").contains(uri.getScheme) && uri.getHost != null then Right(uri)
      else Left(s"ZSTRAWBERRIES_BACKUP_S3_ENDPOINT must be an http(s) URL, not '$text'")
    catch
      case _: IllegalArgumentException =>
        Left(s"ZSTRAWBERRIES_BACKUP_S3_ENDPOINT is not a URL: '$text'")
