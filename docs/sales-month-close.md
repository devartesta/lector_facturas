# Cierre mensual de ventas

Norma de Adrià, 3 de diciembre de 2026: las ventas de SL, LTD e INC no se
recalculan después de las 23:59 del día 1 del mes siguiente, Europe/Madrid.
El cierre entra en vigor a las 00:00 del día 2, incluidos cambios de año y DST.
La captura automática se incorpora desde el cierre de noviembre de 2026 que
se estaba revisando al establecer la norma. No reinterpreta ni sustituye los
cierres históricos anteriores. El veto a recalcular fuera de plazo se aplica
a cualquier mes cerrado, incluidos los anteriores.

El Excel mensual ya publicado es la referencia. Un cierre ausente en
`finance.sales_period_freezes` se conserva leyendo ese archivo original en
Finance, verificando Summary contra Detail y guardando sus importes y hash.
No se consulta Shopify para rehacer importes, no se redondea de nuevo el neto
como bruto menos IVA y no se modifica el archivo de Drive. Si falta el archivo,
hay duplicados o no es consistente, se detiene la publicación para revisión.
Los cierres ya existentes siempre tienen prioridad y no se sobrescriben.

Los PyG leen el cierre guardado. Las funciones de reparación y sincronización
rechazan las ventas fuera de plazo, aunque se soliciten manualmente mediante
la API. Los datos operativos de Shopify pueden seguir llegando; no cambian las
ventas contables cerradas. Una corrección requiere una decisión expresa y
documentada; no se reabre ni se imputa un ajuste automáticamente.

El día 2 a las 04:00 Europe/Madrid está programada en este chat una auditoría
de solo lectura por sociedad: PyG web y Excel, ventas, conciliación y extractos,
derechos de cobro, liquidaciones, comisiones y consolidado. Guarda un informe
con diferencias al céntimo y sus casos. No modifica cierres ni envía correos.
