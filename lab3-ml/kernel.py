import numpy as np
import matplotlib.pyplot as plt



def gaussian_kernel(x, h):
    u = x / h
    return np.exp(-u**2)

def distance(h):
    x = np.linspace(-500, 500, 400)  
    y = gaussian_kernel(x, h)  

    # Plot the function
    plt.plot(x, y, label='k(u) = exp(-||u||²)')

    # Add labels and title
    plt.xlabel('x (dist in km)')
    plt.ylabel('k(u)')
    plt.title('Gaussian Kernel (Distance) h = 250')
    plt.grid(True)
    plt.legend()

    # Save the plot as PNG
    plt.savefig("plot_dist.png", dpi=300)  # dpi=300 for high resolution

    plt.clf()
    plt.cla()



def date(h):
    x = np.linspace(-50, 50, 400)  
    y = gaussian_kernel(x, h)  

    # Plot the function
    plt.plot(x, y, label='k(u) = exp(-||u||²)')

    # Add labels and title
    plt.xlabel('x (date in days)')
    plt.ylabel('k(u)')
    plt.title('Gaussian Kernel (Date) h = 15')
    plt.grid(True)
    plt.legend()

    # Save the plot as PNG
    plt.savefig("plot_date.png", dpi=300)  # dpi=300 for high resolution

    plt.clf()
    plt.cla()

def time(h):
    x = np.linspace(-12, 12, 400)  
    y = gaussian_kernel(x, h)  

    # Plot the function
    plt.plot(x, y, label='k(u) = exp(-||u||²)')

    # Add labels and title
    plt.xlabel('x (time in hours)')
    plt.ylabel('k(u)')
    plt.title('Gaussian Kernel (Time) h = 3')
    plt.grid(True)
    plt.legend()

    # Save the plot as PNG
    plt.savefig("plot_time.png", dpi=300)  # dpi=300 for high resolution

    plt.clf()
    plt.cla()

distance(250)
date(15)
time(3)

