package es.dmr.uimp.common

// JSON muy basico para los mensajes de salida. Son objetos planos, asi que no
// merecia la pena meter una libreria mas en el jar.
object Json {

  def obj(fields: (String, Any)*): String =
    fields.map { case (key, value) => quote(key) + ":" + toJson(value) }.mkString("{", ",", "}")

  private def toJson(value: Any): String = value match {
    case null | None => "null"
    case Some(inner) => toJson(inner)
    case s: String => quote(s)
    case d: Double => if (d.isNaN || d.isInfinite) "null" else BigDecimal(d).bigDecimal.stripTrailingZeros.toPlainString
    case f: Float => toJson(f.toDouble)
    case n: Number => n.toString
    case b: Boolean => b.toString
    case items: Iterable[_] => items.map(toJson).mkString("[", ",", "]")
    case other => quote(other.toString)
  }

  // escapa comillas, barras y caracteres de control (la linea original va en algunos mensajes)
  private def quote(s: String): String = {
    val sb = new StringBuilder("\"")
    s.foreach {
      case '"' => sb.append("\\\"")
      case '\\' => sb.append("\\\\")
      case '\n' => sb.append("\\n")
      case '\r' => sb.append("\\r")
      case '\t' => sb.append("\\t")
      case c if c < ' ' => sb.append("\\u%04x".format(c.toInt))
      case c => sb.append(c)
    }
    sb.append('"').toString
  }
}
