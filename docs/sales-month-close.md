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

## Controles de ventas y logística

- El lote de ventas de `daily-data-batch` comprueba la fecha de Madrid y las
  capturas antes de cada intento y antes del commit. Ejecuta las consultas y
  los controles en una transacción. Si falla un control, llega el cierre o
  cambia la huella de las capturas, se descarta la transacción completa.
  Los SQL mensuales rechazan meses cerrados incluso fuera del programador.
  El paso 008 instala protecciones en las tablas de trabajo, el histórico
  compartido y las capturas. No ejecutar DDL manual sobre esas tablas.
- Un mes cerrado se lee de la captura también en conciliación y en los
  cobros manuales. Si falta una captura mensual obligatoria, recuperar solo
  el Excel publicado y validado. Al cambiar de año se incluye diciembre.
  El botón de regenerar no puede publicar un informe o conciliación cerrados.
- Un reembolso de SL tardío confirmado en EUR se registra como movimiento
  nuevo en el primer periodo abierto, no como corrección del cerrado.
  Se descuenta lo ya abonado según cierres consecutivos y se conserva la
  evidencia de las transacciones en `shopify.refund_balance_sl`. Los pendientes
  no se descuentan. Sin cierres consecutivos o con saldo ambiguo, revisar.
- Solo SL: en el periodo abierto, cada actualización del informe trae
  la última asignación de producción por SKU de Matrixfy y los envíos GLS/UPS.
  Se excluyen pruebas y propuestas retenidas. Un pedido mantiene una sola
  fila en Detail y su tipo aplicado. Summary desglosa por fábrica, país y tipo;
  los pedidos mixtos cuentan en cada fábrica, pero una sola vez en el total.
  El reparto usa el valor de los artículos tras descuentos, con el residuo
  de céntimos en la mayor participación. Sin base de reparto no se inventan
  ponderaciones. Las fechas son de Madrid: se muestra la última entrega si
  todos los envíos están completos y no hay retorno; si no, queda vacía.
  Los datos logísticos se conservan tal como se publicaron. No se completan
  fechas después del cierre, tampoco cuando llega un tracking más reciente.
