#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* Estos hilos se ejecutan a la vez, el reto es coordinarlos para que no se pisen los datos ni nadie se quede bloqueado esperando una vacuna que nunca llega*/

/* Cinco centros de vacunación donde se guardan las dosis*/
#define NUM_CENTROS 5 

/* 3 fábricas que producen lotes de vacunas y las reparten */
#define NUM_FABRICAS 3 

/* Un númeroN de habitantes (que van llegando en 10 tandas) que eligen un centro, van hasta allí y se vacunan*/
#define NUM_TANDAS 10 


/**/
#define ENTRADA_DEFECTO "entrada_vacunacion.txt"

#define SALIDA_DEFECTO "salida_vacunacion.txt"

/* Estructura con los parametros leidos del fichero de entrada */
typedef struct {
    /* Número total de personas que se van a vacunar*/
    int habitantes;

    /*Cuantas vacunas tiene guardadas cada centro antes de que empiece nada*/
    int vacunas_iniciales;

    /*Mínimo de vacunas que produce una fábrica cada vez que fabrica un lote*/
    int min_vac_tanda;
    /*Máximo de vacunas que produce una fábrica en un lote, (al fabricar, elige un número al azar entre min_vac_tanda y max_vac_tanda)*/
    int max_vac_tanda;

    /*Tiempo mínimo que tarda una fábrica en producir un lote de vacunas*/
    int min_tiempo_fab;
    /*Tiempo máximo que tarda una fábrica en producir un lote*/
    int max_tiempo_fab;

    /*Tiempo máximo que tarda el camión de la fábrica en llevar las vacunas a un centro (el mínimo siempre es 1)*/
    int max_tiempo_reparto;

    /* El tiempo máximo que tarda un habitante en enterarse de que le han citado para vacunarse*/
    int max_tiempo_reaccion;

    /* Tiempo máximo que tarda un habitante en llegar desde su casa hasta el centro de vacunación que eligió*/
    int max_tiempo_desplazamiento;
} datos_entrada_t;

/* Creamos la variable global donde se guardarán los datos del struct, esta variable solo es visible dentro de este archivo .c */
static datos_entrada_t cfg;

/* Fichero de salida para ir escribiendo todo lo que pasa en salida_vacunacion.txt a la vez que sale por pantalla */
static FILE *fichero_salida = NULL;

/* Recursos compartidos del sistema de vacunacion */

/*Cuántas vacunas hay fisicamente en la nevera de cada centro listas para ponerse ahora mismo*/
static int vacunas_centro[NUM_CENTROS];

/*Cuántas vaucnas ya han fabricado las fábricas y vienen en camión de camino a cada centro (todavía no han llegado, pero ya están asignadas)*/
static int en_reparto_centro[NUM_CENTROS];

/* Cúantos habitantes ya han elegido ese centro y están yendo hacia allí, pero aún no han llegado.*/
static int en_camino_centro[NUM_CENTROS];

/*Cuántos habitantes ya estan en el centro haciendo cola (esperando a que haya una vacuna libre)*/
static int esperando_centro[NUM_CENTROS];

/* Cuántos habitantes ya se han vacunado en cada centro. Sirve para las estadísticas finales y para que las fábricas sepan que centros tienen más movimiento*/
static int vacunados_centro[NUM_CENTROS];

/* El total acumulado de vacunas que han llegado las fábricas en cada centro a lo largo de toda la simulación (solo para imprimirlo en las estadísticas finales)*/
static int recibidas_centro[NUM_CENTROS];

/* Contadores de produccion de las fabricas */

/* Cuantas vacunas le faltan por producir a cada fábrica. En main se reparte el total de habitantes entre las 3, y cada fábrica va restando de aquí hasta llegar a 0*/
static int por_fabricar[NUM_FABRICAS];

/* 
    Cuántas vacunas ha fabricado ya cada fábrica (el contador opuesto al anterior, para las estadisticas finales).
    Es decir cuando por_fabricar[i] disminulle entonces fabricadas_fabrica[i] aumenta
*/
static int fabricadas_fabrica[NUM_FABRICAS];

/*Guardamos cuántas vacunas ha entregado la fabrica en el centro, por ejemplo cuantas vacunas ha entregado la fabrica 1 en el centro 3*/
static int entregas_fabrica_centro[NUM_FABRICAS][NUM_CENTROS];

/* 
    Mecanismos de sincronizacion 
    Como todos los hilos (fábricas y habitantes) van a leer y modificar los arrays al mismo tiempo, hace falta hilos para quue se coordinen
*/

/* 
    Sirve para proteger todos los arrays de centros y fábricas
    Si un hilo quiere leer o cambiar cualquiera de esos contadores, primero cerramos mutex_datoa, hace lo que tiene que hacer y luego lo vuelve a abrir
*/
static pthread_mutex_t mutex_datos;

/*Sirve para escribir mensajes por pantalla y en fichero_salida, asi evitamos que dos hilos escriban a la vez y salgan frases mezcladas a medias*/
static pthread_mutex_t mutex_log;

/*Un candado solo para llamar a rand(). Solo es seguro si lo llama un hilo a la vez*/
static pthread_mutex_t mutex_rand;

/* Un array de 5 variables de condición (una para cada centro)*/
static pthread_cond_t cond_centro[NUM_CENTROS];


/* Escribe una linea simultaneamente por stdout y en el fichero de salida , al pasarle el parametro ..., no sabes cuantos datos vamos a pasar*/
static void registrar_mensaje(const char *formato, ...)
{
    /* Es un tipo especial de <stdarg.h> que guarda esa lista de datos extra. Se crean dos porque al usar una con vprinf se "gasta" y no se puede volver a usar para el archivo*/
    va_list args_pantalla; /* va_list es un puntero especial (como un dedo señalando los argumentos uno detrás de otro en memoria )*/
    va_list args_fichero; 

    /*Cerramos el candado por si les da por escribir a la vez, asi el segundo tiene que esperar a que el primero termine su frase entera*/
    pthread_mutex_lock(&mutex_log);

    /* Llena args_pantalla con ..., el puntero apunta justo despues de la variable "formato", es decir de nuesro array de caracteres*/
    va_start(args_pantalla, formato);

        /* 
            Reemplazamos las variables dentro del formato por las que hemos escrito en "..." Ejemplo:
            formato: "Habitantes: %d\n", ...: 100 -> entonces tendriamos Habitantes: 100\n" en este caso el puntero va_list apuntara con el dedo a 100, pero si tuveira por ejemplo 100 , 22, apuntaria primero a 100 y luego a 22

            vprintf lee formato: Cada vez que ve un %d, coge el número al que apunta args_pantalla y avanza el puntero al siguiente
            Primer %d → lee 1 y avanza al 15.
            Segundo %d → lee 15 y avanza al 3.
            Tercer %d → lee 3 y llega al final.
    */
    vprintf(formato, args_pantalla);

    /*limpia args_pantalla*/
    va_end(args_pantalla);

    /*forzamos a que salga ya en la terminal*/
    fflush(stdout);

    /*Ahora escribimso en el fichero de salida*/
    if (fichero_salida != NULL) {

        /*Hacemos lo mismo, llenamos ahora args_fichero con ...*/
        va_start(args_fichero, formato);

        /* Sustituimos y escribimos lo mismo en salida_vacunacion.txt*/
        vfprintf(fichero_salida, formato, args_fichero);

        /*Limpiamos args_fichero*/
        va_end(args_fichero);

        /*Guardamos en disco inmediatamente*/
        fflush(fichero_salida);
    }

    /* Abrimos el candado de nuevo porque lo habiamos cerrado*/
    pthread_mutex_unlock(&mutex_log);
}



/* Devuelve un entero aleatorio en [min, max] protegiendo rand() */


static int aleatorio_rango(int min, int max)
{
    /* Recibe dos números enteros y devuelve un entero al zara entre esos dos, ambos incluidos*/

    /* guarda el número aleatorio*/
    int valor;

    /* Comprobamos que max es superior a min*/
    if (max <= min)
        return min;

    /* Cerramos el candado porque si dos hilos*/
    pthread_mutex_lock(&mutex_rand);
    valor = min + (rand() % (max - min + 1));
    pthread_mutex_unlock(&mutex_rand);
    return valor;
}

/* Simula el paso de tiempo (1 unidad = 5 ms) */
/* Su objetivo es pausar el hilo actual para simular tiempos de la vida real (fabricar un lote, llevar el camión, desplazarse al centro)*/
static void esperar_unidades(int unidades)
{
    /*Usamos una estructura estandar de <time.h> que pide la función nanosleep*/
    struct timespec ts;

    /*Variable para calcular el tiempo total en nanosegundos sin desbordar un int*/
    long ns_totales;
    
    if (unidades <= 0)
        return;
    /* Convertimos las unidades a nanosegundos*/
    ns_totales = (long)unidades * 5000000L;

    /*Segundos enteros y nanosegundos restantes*/
    ts.tv_sec = ns_totales / 1000000000L;
    ts.tv_nsec = ns_totales % 1000000000L;
    
    /* Con nanaosleep(&ts, &ts) duerme el hilo el tiempo indicado en el primer &ts*/
    /* El segundo argumento es donde nanosleep guarda el tiempo que faltaba por dormir si el sistema interrumpe la siesta antes de tiempo por una señal del sistema operativo*/
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {
        /* Si una senal interrumpe la espera, continuamos el resto */
    }
}

/* Lee los 9 enteros del fichero de configuracion y valida los rangos */
static int leer_configuracion(const char *ruta)
{
    /* Recibe la ruta del fichero de entrada (por ejemplo "entrada_vacunacion.txt")*/

    /* Puntero al archio que vamos a abrir para leerlo*/
    FILE *fp;
    /* Array temporal donde guardaremos los 9 números enteros del fichero*/
    int valores[9];

    /* Indice para el bucle for*/
    int i;

    /* Abrimos  el fichero en ruta en modo lectura*/
    fp = fopen(ruta, "r");

    /*Comprobamos que el fichero no esté vacio*/
    if (fp == NULL) {
        /* Escribimos el mensaje de error en la salida estándar de errores*/
        fprintf(stderr, "Error al abrir el fichero de entrada '%s': %s\n",
                ruta, strerror(errno));
        return -1;
    }
    
    /* El bucle se repite 9 veces (i de 0 a 8) para leer cada número de entrada_vacuncion.txt*/
    for (i = 0; i < 9; i++) {
        /* Intentamos leer el entero %d saltando espacios y saltos de línea, y lo guarda en la dirección de memoria &valores[i]*/
        if (fscanf(fp, "%d", &valores[i]) != 1) {
            fprintf(stderr, "Formato incorrecto en '%s': se esperan 9 enteros\n",ruta);
            fclose(fp);
            return -1;
        }
    }

    fclose(fp);

    /* Guardamos los valores en la estructura glboal cfg*/
    /* 
        Copiamos cada posición del array temporal valores en el campo correspondiente del structa global cfg
        Para que el resto del programa pueda acceder a ellos por nombre y no por índice
    */

    cfg.habitantes = valores[0];
    cfg.vacunas_iniciales = valores[1];
    cfg.min_vac_tanda = valores[2];
    cfg.max_vac_tanda = valores[3];
    cfg.min_tiempo_fab = valores[4];
    cfg.max_tiempo_fab = valores[5];
    cfg.max_tiempo_reparto = valores[6];
    cfg.max_tiempo_reaccion = valores[7];
    cfg.max_tiempo_desplazamiento = valores[8];


    /*
        Validación de valores:
        Comprueba que los datos tengan sentido lógico
    */
    if (cfg.habitantes < 0 || cfg.vacunas_iniciales < 0 ||
        cfg.min_vac_tanda <= 0 || cfg.max_vac_tanda < cfg.min_vac_tanda ||
        cfg.min_tiempo_fab < 0 || cfg.max_tiempo_fab < cfg.min_tiempo_fab ||
        cfg.max_tiempo_reparto < 1 || cfg.max_tiempo_reaccion < 1 ||
        cfg.max_tiempo_desplazamiento < 1) {
        fprintf(stderr, "Valores de configuracion invalidos en '%s'\n", ruta);
        return -1;
    }

    return 0;
}

/* Imprime el resumen de configuracion inicial */
static void imprimir_configuracion(void)
{
    
    registrar_mensaje("VACUNACIÓN EN PANDEMIA: CONFIGURACIÓN INICIAL\n");
    registrar_mensaje("Habitantes: %d\n", cfg.habitantes);
    registrar_mensaje("Centros de vacunación: %d\n", NUM_CENTROS);
    registrar_mensaje("Fábricas: %d\n", NUM_FABRICAS);
    registrar_mensaje("Vacunados por tanda: %d\n", cfg.habitantes / NUM_TANDAS);
    registrar_mensaje("Vacunas iniciales en cada centro: %d\n", cfg.vacunas_iniciales);
    registrar_mensaje("Vacunas totales por fábrica: %d\n", cfg.habitantes / NUM_FABRICAS);
    registrar_mensaje("Mínimo número de vacunas fabricadas en cada tanda: %d\n",
                      cfg.min_vac_tanda);
    registrar_mensaje("Máximo número de vacunas fabricadas en cada tanda: %d\n",
                      cfg.max_vac_tanda);
    registrar_mensaje("Tiempo mínimo de fabricación de una tanda de vacunas: %d\n",
                      cfg.min_tiempo_fab);
    registrar_mensaje("Tiempo máximo de fabricación de una tanda de vacunas: %d\n",
                      cfg.max_tiempo_fab);
    registrar_mensaje("Tiempo máximo de reparto de vacunas a los centros: %d\n",
                      cfg.max_tiempo_reparto);
    registrar_mensaje("Tiempo máximo que un habitante tarda en ver que está citado para vacunarse: %d\n",
                      cfg.max_tiempo_reaccion);
    registrar_mensaje("Tiempo máximo de desplazamiento del habitante al centro de vacunación: %d\n",
                      cfg.max_tiempo_desplazamiento);
    registrar_mensaje("PROCESO DE VACUNACIÓN\n");
}

/*
 * Reparte 'lote' vacunas entre los 5 centros segun la demanda actual.
 * Debe llamarse con mutex_datos bloqueado.
 */
static void calcular_reparto(int lote, int envio[NUM_CENTROS])
{
    /* Para cada centro, cúantas vacunas le faltan urgentemente para cubrir a los habitantes que ya están en cola o en camino*/
    int deficit[NUM_CENTROS];

    /* Gurda la demanda - oferta de cada centro para comparar cuál está más necesitado respecto a su tráfico histórico*/
    int necesidad[NUM_CENTROS];

    /* Para un centro concreto, cuántas vacunas tiene disponibles (en sitio + en reparto)*/
    int oferta;

    /* Cuantas vacuna necesita un centro concreto*/
    int demanda;

     /*La suma de los 5 valores de definit[]. Sirve para saber si todavia queda algún centro con urgencia sin cubrir*/
    int deficit_total;

    /*Cuantas vacunas del lote quedna aún por asignar*/
    int restante;

    /* El valor más alto encontrado en necesidad[] durante la búsqueda del centro más necesitado */
    int max_necesidad;

    /* El índice 0 a 4 del centro que obtuvo ese max_necesidad,*/
    int elegido;

    /* Indice del bucle para recorrer los centros*/
    int c;

    deficit_total = 0;

    /* Calcular a qué centros les faltan vacunas ya*/
    for (c = 0; c < NUM_CENTROS; c++) {
        /**/
        envio[c] = 0;
        oferta = vacunas_centro[c] + en_reparto_centro[c];
        demanda = en_camino_centro[c] + esperando_centro[c];
        deficit[c] = (demanda > oferta) ? (demanda - oferta) : 0;
        deficit_total += deficit[c];
    }

    restante = lote;

    /* Primero cubrimos a los centros con habitantes esperando o en camino sin dosis */
    while (restante > 0 && deficit_total > 0) {
        for (c = 0; c < NUM_CENTROS && restante > 0; c++) {
            if (deficit[c] > 0) {
                envio[c]++;
                deficit[c]--;
                deficit_total--;
                restante--;
            }
        }
    }

    /*
     * El sobrante de la tanda se reparte priorizando los centros con menos
     * existencias respecto a los habitantes que ya han acudido a ellos.
     */
    while (restante > 0) {
        elegido = 0;
        for (c = 0; c < NUM_CENTROS; c++) {
            oferta = vacunas_centro[c] + en_reparto_centro[c] + envio[c];
            demanda = en_camino_centro[c] + esperando_centro[c] + vacunados_centro[c];
            necesidad[c] = demanda - oferta;
            if (c == 0 || necesidad[c] > max_necesidad) {
                max_necesidad = necesidad[c];
                elegido = c;
            }
        }

        /* Si hay empate o valores parecidos, repartimos equilibrando envio */
        if (restante >= NUM_CENTROS && max_necesidad <= 0) {
            for (c = 0; c < NUM_CENTROS && restante > 0; c++) {
                envio[c]++;
                restante--;
            }
        } else {
            envio[elegido]++;
            restante--;
        }
    }
}

/* Funcion ejecutada por cada uno de los 3 threads fabrica */
static void *hilo_fabrica(void *arg)
{
    int id;
    int pendientes;
    int lote;
    int tiempo_fab;
    int tiempo_rep;
    int envio[NUM_CENTROS];
    int c;

    id = *(int *)arg;

    for (;;) {
        pthread_mutex_lock(&mutex_datos);
        pendientes = por_fabricar[id];
        pthread_mutex_unlock(&mutex_datos);

        if (pendientes <= 0)
            break;

        lote = aleatorio_rango(cfg.min_vac_tanda, cfg.max_vac_tanda);
        if (lote > pendientes)
            lote = pendientes;

        tiempo_fab = aleatorio_rango(cfg.min_tiempo_fab, cfg.max_tiempo_fab);
        esperar_unidades(tiempo_fab);

        pthread_mutex_lock(&mutex_datos);
        por_fabricar[id] -= lote;
        fabricadas_fabrica[id] += lote;
        calcular_reparto(lote, envio);
        for (c = 0; c < NUM_CENTROS; c++)
            en_reparto_centro[c] += envio[c];
        pthread_mutex_unlock(&mutex_datos);

        registrar_mensaje("Fábrica %d prepara %d vacunas\n", id + 1, lote);

        for (c = 0; c < NUM_CENTROS; c++) {
            if (envio[c] <= 0)
                continue;

            tiempo_rep = aleatorio_rango(1, cfg.max_tiempo_reparto);
            esperar_unidades(tiempo_rep);

            pthread_mutex_lock(&mutex_datos);
            en_reparto_centro[c] -= envio[c];
            vacunas_centro[c] += envio[c];
            recibidas_centro[c] += envio[c];
            entregas_fabrica_centro[id][c] += envio[c];
            pthread_cond_broadcast(&cond_centro[c]);
            pthread_mutex_unlock(&mutex_datos);

            registrar_mensaje("Fábrica %d entrega %d vacunas en el centro %d\n",
                              id + 1, envio[c], c + 1);
        }
    }

    registrar_mensaje("Fábrica %d ha fabricado todas sus vacunas\n", id + 1);
    return NULL;
}

/*
 * Selecciona un centro para el habitante evitando elegir un centro sin
 * existencias cuando las fabricas ya no tienen vacunas sin asignar suficientes.
 * Debe llamarse con mutex_datos bloqueado.
 */
static int elegir_centro_habitante(void)
{
    int disponibles[NUM_CENTROS];
    int num_disp;
    int sin_asignar;
    int deficit_total;
    int oferta;
    int demanda;
    int c;
    int idx;

    sin_asignar = 0;
    for (c = 0; c < NUM_FABRICAS; c++)
        sin_asignar += por_fabricar[c];

    deficit_total = 0;
    num_disp = 0;
    for (c = 0; c < NUM_CENTROS; c++) {
        oferta = vacunas_centro[c] + en_reparto_centro[c];
        demanda = en_camino_centro[c] + esperando_centro[c];
        if (demanda > oferta)
            deficit_total += (demanda - oferta);
        if (oferta > demanda) {
            disponibles[num_disp] = c;
            num_disp++;
        }
    }

    /*
     * Mientras las fabricas aun tengan vacunas por producir por encima del
     * deficit actual, cualquier centro aleatorio podra ser reabastecido.
     * Al final de la campana, se elige entre los centros con dosis libres.
     */
    if (sin_asignar > deficit_total || num_disp == 0)
        return aleatorio_rango(0, NUM_CENTROS - 1);

    idx = aleatorio_rango(0, num_disp - 1);
    return disponibles[idx];
}

/* Funcion ejecutada por cada thread habitante */
static void *hilo_habitante(void *arg)
{
    int id;
    int tiempo_reaccion;
    int tiempo_desp;
    int centro;

    id = *(int *)arg;

    tiempo_reaccion = aleatorio_rango(1, cfg.max_tiempo_reaccion);
    esperar_unidades(tiempo_reaccion);

    pthread_mutex_lock(&mutex_datos);
    centro = elegir_centro_habitante();
    en_camino_centro[centro]++;
    pthread_mutex_unlock(&mutex_datos);

    registrar_mensaje("Habitante %d elige el centro %d para vacunarse\n",
                      id + 1, centro + 1);

    tiempo_desp = aleatorio_rango(1, cfg.max_tiempo_desplazamiento);
    esperar_unidades(tiempo_desp);

    pthread_mutex_lock(&mutex_datos);
    en_camino_centro[centro]--;
    esperando_centro[centro]++;

    while (vacunas_centro[centro] == 0)
        pthread_cond_wait(&cond_centro[centro], &mutex_datos);

    vacunas_centro[centro]--;
    esperando_centro[centro]--;
    vacunados_centro[centro]++;
    pthread_mutex_unlock(&mutex_datos);

    registrar_mensaje("Habitante %d vacunado en el centro %d\n",
                      id + 1, centro + 1);
    return NULL;
}

/* Imprime las estadisticas finales por fabrica y por centro */
static void imprimir_estadisticas(void)
{
    int f;
    int c;

    registrar_mensaje("\nESTADÍSTICA FINAL DEL PROCESO DE VACUNACIÓN\n");
    registrar_mensaje("Fábricas:\n");
    for (f = 0; f < NUM_FABRICAS; f++) {
        registrar_mensaje("Fábrica %d: fabricadas = %d | entregas -> C1: %d, C2: %d, C3: %d, C4: %d, C5: %d\n",
                          f + 1,
                          fabricadas_fabrica[f],
                          entregas_fabrica_centro[f][0],
                          entregas_fabrica_centro[f][1],
                          entregas_fabrica_centro[f][2],
                          entregas_fabrica_centro[f][3],
                          entregas_fabrica_centro[f][4]);
    }

    registrar_mensaje("Centros de vacunación:\n");
    for (c = 0; c < NUM_CENTROS; c++) {
        registrar_mensaje("Centro %d: recibidas = %d, vacunados = %d, sobrantes = %d\n",
                          c + 1,
                          recibidas_centro[c],
                          vacunados_centro[c],
                          vacunas_centro[c]);
    }
}

/* Libera los mecanismos de sincronizacion y cierra el fichero de salida */
static void limpiar_recursos(void)
{
    int c;

    for (c = 0; c < NUM_CENTROS; c++)
        pthread_cond_destroy(&cond_centro[c]);

    pthread_mutex_destroy(&mutex_datos);
    pthread_mutex_destroy(&mutex_log);
    pthread_mutex_destroy(&mutex_rand);

    if (fichero_salida != NULL) {
        fclose(fichero_salida);
        fichero_salida = NULL;
    }
}

int main(int argc, char *argv[])
{
    const char *ruta_entrada;
    const char *ruta_salida;
    pthread_t fabricas[NUM_FABRICAS];
    int ids_fabricas[NUM_FABRICAS];
    pthread_t *hilos_tanda;
    int *ids_tanda;
    int max_tanda;
    int base_tanda;
    int resto_tanda;
    int base_fab;
    int resto_fab;
    int tanda;
    int tam_tanda;
    int siguiente_hab;
    int i;
    int f;
    int c;

    if (argc > 3) {
        fprintf(stderr, "Uso: %s [fichero_entrada [fichero_salida]]\n", argv[0]);
        return EXIT_FAILURE;
    }

    ruta_entrada = (argc >= 2) ? argv[1] : ENTRADA_DEFECTO;
    ruta_salida = (argc == 3) ? argv[2] : SALIDA_DEFECTO;

    if (leer_configuracion(ruta_entrada) != 0)
        return EXIT_FAILURE;

    fichero_salida = fopen(ruta_salida, "w");
    if (fichero_salida == NULL) {
        fprintf(stderr, "Error al abrir el fichero de salida '%s': %s\n",
                ruta_salida, strerror(errno));
        return EXIT_FAILURE;
    }

    srand((unsigned int)time(NULL));

    pthread_mutex_init(&mutex_datos, NULL);
    pthread_mutex_init(&mutex_log, NULL);
    pthread_mutex_init(&mutex_rand, NULL);

    for (c = 0; c < NUM_CENTROS; c++) {
        vacunas_centro[c] = cfg.vacunas_iniciales;
        en_reparto_centro[c] = 0;
        en_camino_centro[c] = 0;
        esperando_centro[c] = 0;
        vacunados_centro[c] = 0;
        recibidas_centro[c] = 0;
        pthread_cond_init(&cond_centro[c], NULL);
    }

    /* Repartimos el total de habitantes entre las 3 fabricas de forma exacta */
    base_fab = cfg.habitantes / NUM_FABRICAS;
    resto_fab = cfg.habitantes % NUM_FABRICAS;
    for (f = 0; f < NUM_FABRICAS; f++) {
        por_fabricar[f] = base_fab + (f < resto_fab ? 1 : 0);
        fabricadas_fabrica[f] = 0;
        ids_fabricas[f] = f;
        for (c = 0; c < NUM_CENTROS; c++)
            entregas_fabrica_centro[f][c] = 0;
    }

    base_tanda = cfg.habitantes / NUM_TANDAS;
    resto_tanda = cfg.habitantes % NUM_TANDAS;
    max_tanda = base_tanda + (resto_tanda > 0 ? 1 : 0);

    hilos_tanda = NULL;
    ids_tanda = NULL;
    if (max_tanda > 0) {
        hilos_tanda = malloc((size_t)max_tanda * sizeof(*hilos_tanda));
        ids_tanda = malloc((size_t)max_tanda * sizeof(*ids_tanda));
        if (hilos_tanda == NULL || ids_tanda == NULL) {
            fprintf(stderr, "Error al reservar memoria para la tanda\n");
            free(hilos_tanda);
            free(ids_tanda);
            limpiar_recursos();
            return EXIT_FAILURE;
        }
    }

    imprimir_configuracion();

    for (f = 0; f < NUM_FABRICAS; f++) {
        if (pthread_create(&fabricas[f], NULL, hilo_fabrica, &ids_fabricas[f]) != 0) {
            fprintf(stderr, "Error al crear el hilo de la fábrica %d\n", f + 1);
            pthread_mutex_lock(&mutex_datos);
            for (c = 0; c < NUM_FABRICAS; c++)
                por_fabricar[c] = 0;
            pthread_mutex_unlock(&mutex_datos);
            while (f > 0) {
                f--;
                pthread_join(fabricas[f], NULL);
            }
            free(hilos_tanda);
            free(ids_tanda);
            limpiar_recursos();
            return EXIT_FAILURE;
        }
    }

    siguiente_hab = 0;
    for (tanda = 0; tanda < NUM_TANDAS; tanda++) {
        tam_tanda = base_tanda + (tanda < resto_tanda ? 1 : 0);
        for (i = 0; i < tam_tanda; i++) {
            ids_tanda[i] = siguiente_hab;
            siguiente_hab++;
            if (pthread_create(&hilos_tanda[i], NULL, hilo_habitante, &ids_tanda[i]) != 0) {
                fprintf(stderr, "Error al crear el hilo del habitante %d\n",
                        ids_tanda[i] + 1);
                while (i > 0) {
                    i--;
                    pthread_join(hilos_tanda[i], NULL);
                }
                for (f = 0; f < NUM_FABRICAS; f++)
                    pthread_join(fabricas[f], NULL);
                free(hilos_tanda);
                free(ids_tanda);
                limpiar_recursos();
                return EXIT_FAILURE;
            }
        }

        for (i = 0; i < tam_tanda; i++)
            pthread_join(hilos_tanda[i], NULL);
    }

    for (f = 0; f < NUM_FABRICAS; f++)
        pthread_join(fabricas[f], NULL);

    registrar_mensaje("Vacunación finalizada\n");
    imprimir_estadisticas();

    free(hilos_tanda);
    free(ids_tanda);
    limpiar_recursos();
    return EXIT_SUCCESS;
}
